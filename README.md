# streaming-lab

[![correctness-suite](https://github.com/a8356555/streaming-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/a8356555/streaming-lab/actions/workflows/ci.yml)

> **Exactly-once is not a switch — it is "progress and data in one transaction."**
> This repo builds a Kafka → ClickHouse + Iceberg dual-path pipeline, commits Kafka
> offsets *inside the Iceberg snapshot* alongside the data, and then proves it: an
> independent ground truth, a real `kill -9` recovery, and a safe-watermark seam
> that counts every event exactly once.

## What Phase 1 proves (measured, not claimed)

100,000 order events (`order_created` / `order_cancelled`, append-only; GMV = the
algebraic sum) flow through both paths. The seam query reads one safe watermark T
and splits: Iceberg authoritative for `event_time < T`, ClickHouse for `>= T`.

| result | number |
|---|---|
| seam-combined count == independent ground truth | 100,000 == 100,000 |
| seam-combined GMV == ground truth (exact Decimal) | 10,037,799.94 == 10,037,799.94 |
| seam split at T | lake 99,341 (<T) + ClickHouse 659 (>=T) |
| survives `kill -9` of the landing job (4 hard kills) | no loss, no duplicate rows |
| correctness + chaos suite | **17 passed in ~2.5 min** (2026-12-26) |

The offsets live in the snapshot summary, so recovery resumes from the last
committed offset. A crash between the Parquet write and the commit leaves an
invisible orphan file, never a double count — that is the whole point.

## What Phase 2 proves (then attacks it)

The same events are run through the correct path and a naive one (offsets committed
to the consumer group on a timer, separately from the data write), under identical
faults. Each row asserts the failure *actually happens*, then that the fix holds:

| attack | naive / broken | correct / fixed |
|---|---|---|
| real `kill -9` at the commit point | **40% permanent loss** (30,000 / 50,000) | **0% loss** (50,000 = ground truth) |
| late event (5s behind, window too small) | seam drops it (ground truth − 1) | conservative static window keeps it, T stays monotonic (= ground truth) |
| producer-retry duplicate (2,000) | raw count +10% | dedup by event_id = ground truth |
| one-sided CH drift (cancel→create) | GMV is **149% too high** (2.5× the correct figure), reconciliation alerts | no drift → no alert |

Same crash, same events. The 40% loss comes from commit *order*, not from Kafka holding
the offset: at the crash point the naive job had saved its progress but not yet written
the data. Data first, then offset would duplicate rows instead of losing them; one commit
for both does neither. Full table + mutation self-checks: [`docs/FINDINGS.md`](docs/FINDINGS.md).

## Quickstart

```bash
make up      # start Redpanda + ClickHouse + MinIO + app (single node, all local)
make init    # create the orders topic (4 partitions) + Iceberg table
make demo    # run the correctness suite -> 17 passed
```

`make demo-pipeline` runs the canonical pipeline live (generate → land → seam query).

## How it fits together

```
event-gen --> Redpanda(orders) --+--> ClickHouse (Kafka engine + MV)      [seconds fresh, >= T]
                                 |
                                 +--> Python landing job --> Parquet + Iceberg commit  [minutes, < T]
                                        offsets + watermark T stamped INTO the snapshot summary (atomic)

seam query: read latest snapshot -> T -> Iceberg(event_time < T) UNION ClickHouse(event_time >= T)
```

- `src/streaming_lab/lake/landing_job.py` — the heart: manual offsets, atomic offset-in-snapshot commit.
- `src/streaming_lab/lake/watermark.py` — per-partition-min safe watermark.
- `src/streaming_lab/query/seam.py` — single-T union.
- `src/streaming_lab/naive_mode/` — the 2023 dual-write path, kept unmodified as the Phase 2 antagonist.

## Non-goals

No CDC upsert / mutable rows (append-only only — see [ADR-003](docs/decisions/003-why-append-only.md));
no load test (planned in [`docs/roadmap.md`](docs/roadmap.md), not done); no autoscaling, multi-region, schema registry, or
HTTP serving endpoint. One landing writer, one ClickHouse node, one MinIO node.

## Decisions

Phase plan: [`docs/phases/phase-1-plan.md`](docs/phases/phase-1-plan.md)
(interface contracts) → tests. ADRs (options → choice → rejected-why → reversal trigger)
in [`docs/decisions/`](docs/decisions/).

## Provenance

In 2023 I wrote a dual-write pipeline and believed it was a reasonable design. This repo
keeps that path (`src/streaming_lab/naive_mode/`), tests where it produces wrong numbers,
and rebuilds a version that does not.
