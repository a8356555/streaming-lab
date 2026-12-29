# ADR-002: Watermark T strategy — lateness window, idle partitions, monotonicity

> Terminology: T is MONOTONIC and never decreases. The Phase 2 late-event "fix" is
> a conservative *static* lateness window, not a runtime rollback of a published T
> (option G below, which stays rejected).

> Status: **ACCEPTED** — ratified by Alan 2026-07-11

## Context

T is the safe watermark that splits the seam: lake authoritative for
`event_time < T`, ClickHouse for `event_time >= T`. Safety requires: every event
with `event_time < T` is already in the lake. If T advances too aggressively, a
still-in-flight late event with `event_time < T` is dropped by the seam (loss). If
too conservatively, fresh data sits below T and the "seconds-fresh" promise erodes.

Two failure modes to defend against:
1. **Out-of-order events** — event_time not monotonic with offset.
2. **Idle partitions** — a partition delivers nothing, so its contribution to the
   watermark is unknown; advancing T past it risks dropping its future old events.

## Options

**Lateness handling**
- A. **Static window W**, `T = min_p(max_event_time_p) - W` (chosen default).
  Per-partition max, then min across partitions, minus a fixed W. Safe under the
  bounded-out-of-orderness ≤ W assumption. Simple, predictable, testable.
- B. Adaptive/percentile window (learn W from observed lateness).
  Better freshness, but T becomes data-dependent and hard to reason about; a
  mis-estimate silently drops data.
- C. No window, `T = min offset frontier's event_time`. Maximally safe but T
  crawls and freshness collapses.

**Idle partitions**
- D. **Hold**: an unseen/idle partition prevents T from advancing (chosen default).
  Correct but not live — one idle partition stalls the whole watermark.
- E. **Idle timeout**: after N seconds of silence, mark a partition idle and
  exclude it from the min. Restores liveness at the cost of a safety assumption
  ("an idle partition won't suddenly emit old data").

**When the assumption breaks (a truly late event arrives with event_time < T)**
- F. **Do nothing** — the seam has already dropped it (the failure Phase 2 will
  measure and visualize).
- G. **Roll T back** — not allowed if T is published/monotonic; would double-count.
- H. **Side-path**: route late-but-below-T events to a correction/late table and
  reconcile (Phase 2/3 territory, ties into the reconciliation job).

## Recommendation (proposal only)

Phase 1 default: **A + D + F** — static W, per-partition min, hold on idle, and
*let* the assumption-violation be a visible failure. This keeps the safety
property provable for the walking skeleton and sets up Phase 2 to *inject*
lateness that breaks the ≤ W assumption and quantify the resulting seam loss,
motivating **E** (idle timeout) and **H** (late side-path) as measured upgrades.

## Decision

**Phase 1 default A + D + F** — static window W, per-partition min, hold on idle,
and let an assumption-violation be a visible failure (ratified by Alan 2026-07-11).

- **What the code does.** `compute_watermark` takes the smallest per-partition
  maximum event time, subtracts `lateness_window_ms` (1000 ms by default,
  `src/streaming_lab/config.py`), and never returns less than the previous T
  (`src/streaming_lab/lake/watermark.py`). If an expected partition has delivered
  nothing yet, T stays where it was.
- **Why per-partition min.** A single global maximum comes from the fastest
  partition, while a slower one may still hold older rows. The unit test
  `test_watermark_unit.py::test_min_across_partitions_not_max` shows that case.
- **Why a fixed window.** With a fixed W the safety condition is one sentence:
  within a partition, no event arrives more than W behind the newest one. The unit
  tests check it with plain numbers. A window learned from past data would make T
  depend on that data, and a wrong estimate drops rows without any error.
- **Why hold on a quiet partition.** A partition that has delivered nothing gives no
  bound on what it may still deliver. Holding T only makes the lake side older.
  The query stays correct as long as ClickHouse still holds every row at or above T.
- **Evidence.** With one event 5,000 ms late, W=1000 gives a seam result one short
  of ground truth and W=8000 gives the exact result
  (`tests/test_chaos_late_events.py`). The landing job records
  `observed_max_lateness_ms` ≥ 5000 in the snapshot.
- **Cost.** W is picked by hand and nothing adjusts it or warns when the observed
  lateness exceeds it. A larger W leaves more of the query to ClickHouse. One quiet
  partition stops T for all partitions. The late-event test queries while the late
  event is in ClickHouse and not yet in the lake; the result after the lake lands
  it is not asserted.

### Late-event policy (settled in Phase 2)

Phase 2 followed this order: first make the failure visible (option F), then fix
it with a larger static window. T stays monotonic; option G, rolling a published T
back, stays rejected. A late side-path (option H) is backlog and is not built.

**Test coverage gap (tracked):** `test_watermark_safety` is a steady-state check
(all events drained → no loss below T). That T does not run ahead of a partition that
is behind is covered by unit tests (per-partition-min vs global-max) and, since
2026-12-29, by an end-to-end test that holds back 500 orders of one partition: the
global maximum gives 19,500 of 20,000, the per-partition minimum 20,000
(`tests/test_chaos_reorder.py`). The skew is placed by hand. A test in which a
consumer falls behind by itself is not built (see `docs/FINDINGS.md`, S3).

## Reversal trigger

Adopt E (idle timeout) once multi-partition skew stalls freshness in a demo;
adopt H (late side-path) if any consumer of the seam drives a money-affecting
action where dropped late events are unacceptable.
