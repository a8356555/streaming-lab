# ADR-001: Where do Kafka offsets live — Iceberg snapshot vs external checkpoint

> Status: **ACCEPTED** — ratified by Alan 2026-07-11
> This is the load-bearing decision of the whole repo.

## Context

Exactly-once for the lake side means the consumer's progress (Kafka offsets) and
the data it produced (Parquet files) must advance together, atomically. If they
can diverge, a crash produces either loss (offset ahead of data) or duplication
(data ahead of offset). The question is *where* the offsets are committed and
*whether that commit is the same transaction as the data commit.*

## Options

**A. Offsets in the Iceberg snapshot summary (chosen default).**
Each micro-batch writes Parquet and, in the *same* Iceberg commit, stamps the
snapshot summary with the next offsets + watermark T. The SqlCatalog pointer swap
is atomic (a SQLite transaction), so data and progress are one transaction.
Recovery reads offsets from the latest snapshot and seeks.
- For: single source of truth; crash-atomic by construction; no second store to
  keep consistent. (An earlier version of this ADR said Flink's and Kafka
  Connect's Iceberg sinks work the same way. That was never checked for this
  repo, so the comparison is removed.)
- Against: couples offset bookkeeping to the table format; the summary carries
  operational metadata (some consider snapshots "data only"); SqlCatalog is a
  single-writer bottleneck (fine for one landing job).

**B. External checkpoint store (offsets in a separate file/KV/DB).**
Write Parquet, commit Iceberg, then write offsets to a side store.
- For: separation of concerns; offsets queryable without opening table metadata.
- Against: **two commits cannot be atomic** — in the order above, a crash between
  them replays and duplicates the batch; offsets first would lose it instead.
  Requires idempotent replay or a 2PC-ish protocol to paper over. This is the trap
  the repo exists to expose.

**C. Kafka consumer-group offsets (the naive default).**
Let the broker track offsets via `enable.auto.commit` or manual `commit()`.
- For: zero code; the "obvious" approach.
- Against: the consumer-group commit is a *different system* from the Iceberg
  commit — never atomic with the data. Auto-commit can commit offsets for records
  not yet durably written to the lake → silent loss on crash. The loss comes from
  that order: committing manually after the data write duplicates instead. Phase 2
  attacks the offset-first case with manual commits (see `naive_mode/`).

## Recommendation (proposal only)

Default to **A**. It is the only option where "progress and data" is literally one
transaction, which is the definition of exactly-once we are demonstrating. B and C
are kept as the Phase 2 antagonists to *measure* how they fail.

## Decision

**Option A — offsets in the Iceberg snapshot summary** (ratified by Alan 2026-07-11).

- **What the code does.** `LandingJob._commit_batch` passes the next offsets, the
  watermark and a commit sequence number as `snapshot_properties` to one
  `tbl.append` call (`src/streaming_lab/lake/landing_job.py`). On start,
  `read_resume_state` reads them back from the latest snapshot and the consumer is
  assigned those offsets. The consumer-group offset is never committed.
- **Why it fits.** There is one commit, so there is no moment where progress is
  saved and the data is not, or the reverse. A crash before the commit leaves an
  unreferenced Parquet file and unchanged offsets, and the batch is read again.
  Options B and C each need two commits; a crash between them loses or duplicates
  a batch, depending on the order.
- **Evidence.** After 4 hard kills the lake's raw row count equals its distinct
  `event_id` count and the ground truth
  (`tests/test_correctness_crash_restart.py`). The landing job has no write-side
  dedup that could hide a replayed batch. With the same crash point, the
  offset-first naive job ends 20,000 rows short of 50,000 and this job ends exact
  (`tests/test_chaos_crash_naive_vs_correct.py`).
- **Cost.** Progress can only be read by opening the table metadata. The consumer
  group holds no committed offset for this job, so a tool that reads group lag
  cannot see its progress. One writer per table. Parquet files left unreferenced
  by a crash are not cleaned up.

## Known limitation (this repo's SqlCatalog choice)

Option A here is realised with pyiceberg's `SqlCatalog` on SQLite (fewest
components for a local lab). SQLite is single-writer, and under many concurrent
subprocesses plus SIGKILL a freshly opened connection can transiently fail to see
a just-committed table (a stale-WAL / rollback-recovery visibility window). This
surfaced as test-infrastructure flakiness ("table does not exist" only in the full
suite), mitigated by `load_table_with_retry` (reopen a fresh catalog per attempt).

Important scope: this is a property of the **catalog implementation**, not of the
exactly-once decision. SUT correctness rests on the atomicity of the snapshot
commit (offsets + data in one transaction), which SQLite provides per commit; the
flakiness is only about cross-process *read visibility*, never about losing or
duplicating committed data. A REST/JDBC catalog (Nessie, the Iceberg REST fixture,
JDBC) removes the concurrency limitation entirely -- the reason the reversal
trigger below points there.

## Reversal trigger

Revisit only when multiple sinks must coordinate progress, or when the SqlCatalog
single-writer / concurrency limitation above starts to bite -- then move to a
REST/JDBC catalog (still offset-in-snapshot). Never adopt an independently-written
external store; if a downstream needs offsets, derive them from the snapshot.
