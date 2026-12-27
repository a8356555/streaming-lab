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
  keep consistent; identical in spirit to what Flink's Iceberg sink and Kafka
  Connect's Iceberg sink do internally.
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

- Progress and data in one transaction *is* the thesis of the whole repo; anything
  that splits them is the bug the lab exists to expose.
- An external checkpoint store reintroduces a dual-write between the store and the
  lake — the exact store↔lake divergence window we are trying to close, just moved.
- The consumer-group offset (option C) is a different system from the Iceberg
  commit and can never be atomic with the data.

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

> TODO(Alan): 發布前用自己的話改寫本段。
