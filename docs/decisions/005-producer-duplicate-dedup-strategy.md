# ADR-005: Producer-duplicate dedup strategy

> Status: **PROPOSAL** — decision pending Alan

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

> TODO(Alan): confirm A. In your own words: why is "exactly-once Kafka processing"
> not the same as "idempotent against producer retries", and which one does
> offset-in-snapshot actually give you?

## Reversal trigger

Move to C (compaction dedup) when duplicate rows measurably bloat storage or slow
scans; consider B only for a downstream that forbids duplicate rows outright.
