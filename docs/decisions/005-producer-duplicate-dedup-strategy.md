# ADR-005: Producer-duplicate dedup strategy

> Status: **ACCEPTED** — Option A, as implemented (status set 2026-12-27 to match the code)

## Context

Offset-in-snapshot (ADR-001) gives exactly-once *Kafka processing*: a crash never
double-writes, because the just-written Parquet is an invisible orphan until the
commit. It does NOT make the pipeline idempotent against PRODUCER-level duplicates
— the same `event_id` produced twice (a producer retry) is two legitimate Kafka
records at different offsets, both consumed and landed. Phase 2 scenario 2 measures
this: 2,000 duplicates land as 2,000 extra rows (+10% over-count on a 20k base).
The correct GMV/count must dedup by `event_id`.

## Options

**A. Query-time dedup (chosen default, IMPLEMENTED).**
The lake keeps duplicate rows; the seam dedups by event_id at read. This is real in
the SUT: `seam.py` (lake side, duckdb GROUP BY event_id) and `clickhouse.py`
(CH side, GROUP BY event_id), and the reconciliation job dedups the same way.
- For: zero write-path cost; no state in the landing job; the correct number is
  always recoverable. Asserted through the real `seam_query` path
  (test_chaos_duplicate), and a mutation that strips the dedup turns it red.
- Against: storage bloat (duplicate rows persist); every reader must remember to
  dedup (a discipline cost, same shape as the semantic-layer discipline problem).

**B. Landing-time dedup (seen-set of event_ids).**
The landing job holds a set of seen event_ids (reloaded from the lake at startup)
and skips duplicates before writing.
- For: the lake stays clean; readers need no special care.
- Against: unbounded state (all event_ids) or a bounded window that misses late
  retries; and a subtlety — an all-duplicate batch cannot advance the offset
  without a data write, or it reintroduces the offset/data split ADR-001 forbids.

**C. Storage compaction / merge-on-read dedup (backlog).**
Periodic Iceberg rewrite that collapses duplicate event_ids (or a merge key).
- For: clean storage + clean reads, decoupled from the hot path.
- Against: operational machinery (the Iceberg maintenance tax); overkill until
  duplicate volume actually bloats storage.

## Recommendation (proposal only)

Default to **A** for now (it is what the tests assert and it is free), and open
**C** as backlog when duplicate volume is shown to bloat storage. **B** only if a
downstream cannot tolerate duplicate rows at all and query-time dedup is too costly.

## Decision

**Option A — keep duplicates in storage, dedup by `event_id` at query time.**

- **What the code does.** The landing job writes every Kafka record it reads.
  `lake_side` (`src/streaming_lab/query/seam.py`), `seam_side`
  (`src/streaming_lab/realtime/clickhouse.py`) and the reconciliation job
  (`src/streaming_lab/reconcile/job.py`) each group by `event_id` before counting.
- **Why ADR-001 does not cover this.** Offset-in-snapshot guarantees that each Kafka
  record, identified by partition and offset, is written once. A producer retry
  creates a second record at a new offset with the same `event_id`. To the
  consumer it is a new record; only its content marks it as a repeat.
- **Why it fits.** The landing job keeps no extra state, so the commit of ADR-001
  stays as it is. Copies share one `event_time`, so they fall on the same side of
  T and a dedup on each side is enough. Option B needs a set of seen ids, and the
  repo has no basis for choosing its size or lifetime.
- **Evidence.** 20,000 events plus 2,000 duplicates: the lake holds 22,000 rows and
  `seam_query` returns 20,000, equal to ground truth in count and GMV
  (`tests/test_chaos_duplicate.py`).
- **Cost.** Duplicate rows stay in storage. A reader that scans the lake table
  without this dedup over-counts (by 10% in the test). The dedup keeps any one
  copy and does not check that the copies are identical.

## Reversal trigger

Move to C (compaction dedup) when duplicate rows measurably bloat storage or slow
scans; consider B only for a downstream that forbids duplicate rows outright.
