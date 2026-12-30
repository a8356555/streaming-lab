# ADR-003: Append-only event model (why no CDC upsert across the seam)

> Status: **ACCEPTED** — ratified by Alan 2026-07-11

## Context

GMV = money of created-but-not-cancelled orders. There are two ways to model it:
mutate a current-state row per order, or append immutable events and derive state.
The choice determines whether the seam (lake `<T` ∪ CH `>=T`) can stay correct.

## Options

**A. Append-only events, algebraic GMV (chosen default).**
`order_created` contributes `+amount`, `order_cancelled` contributes `-amount`; a
cancellation is a NEW row, never an UPDATE. GMV is a sum over both sides of the
seam.
- For: the seam only ever splits *immutable* rows on T, so each event is counted
  exactly once and a late cancellation is just a newer row that lands on its
  correct side — the algebra self-corrects. State correctness is pushed off the
  seam entirely (design notes §3.2 solution C).
- Against: no first-class "current order state" in the hot path; per-order status
  is a lake-side MERGE, computed separately.

**B. Mutable current-state table + CDC upsert.**
Each order is one row; cancel = UPDATE/DELETE; CH `ReplacingMergeTree` dedupes,
Iceberg does `MERGE`.
- For: intuitive "one row per order"; direct point lookups of order status.
- Against: **T cannot reconcile row *versions* across the seam.** T governs "which
  rows have passed", not "which version of a row each side holds". Near the seam,
  the same order can have a created-version in the lake and a cancelled-version in
  CH (or vice versa) → the two sides disagree and T does not save you. This is the
  deep-water case (design notes §3.2 solution C, red-team finding 2).

## Recommendation (proposal only)

Default to **A** for the entire lab. Append-only is what makes the seam provably
correct with a single T, which is the thesis. Mutable-CDC upsert is explicitly a
backlog item (README non-goals) precisely because it breaks the clean seam and needs
a different mechanism.

## Decision

**Append-only events, algebraic GMV** (ratified by Alan 2026-07-11).

- **What the code does.** Both sides add `amount` for `order_created` and subtract
  it for `order_cancelled` (`lake_side` in `src/streaming_lab/query/seam.py`,
  `_GMV_EXPR` in `src/streaming_lab/realtime/clickhouse.py`). No code path updates
  or deletes a row.
- **Why it fits.** The seam picks one side for each row by comparing its
  `event_time` with a single T. A row never changes, so the two stores cannot hold
  different versions of it. A late `order_cancelled` is a new row that lands on its
  own side of T. With one mutable row per order, the lake could say "created"
  while ClickHouse says "cancelled", and T only compares times, so it cannot tell
  which one is current.
- **Evidence.** S14 in `docs/FINDINGS.md`: a cancellation plus a new order gives the right
  GMV for a corrected order; sending the order again does not.
- **Cost.** The repo has no query for the current status of one order; GMV is the
  only derived number. The sum does not check that a cancellation has a matching
  creation.

## Reversal trigger

Open the CDC-upsert backlog (Paimon / equality-deletes / temporal join) only after
Phase 3, and only if a target use case genuinely needs mutable current-state at
the seam rather than a lake-side derived table.
