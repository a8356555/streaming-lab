# streaming-lab

[![correctness-suite](https://github.com/a8356555/streaming-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/a8356555/streaming-lab/actions/workflows/ci.yml)

**The question: what was revenue, and is the number still right after a late order,
a duplicate, a crash or a restart?**

This repo runs order events through two small pipelines. For sixteen failure
scenarios it compares a wrong setup with a right setup. In every one a test
asserts that the wrong setup misses the ground truth. The right number is checked
against a ground truth computed straight from the generated orders, as an exact
Decimal (S5: no alert).

| # | what happens | wrong setup gives | right setup gives |
|---|---|---|---|
| S1 | an event arrives 5 s late | count short by 1 | exact (wider lateness window) |
| S6 | an order arrives after its hour closed | 150.00 for 175.00, no trace | 150.00 + 25.00 in a late table |
| S2 | 2,000 events are sent twice | 22,000 rows for 20,000 | 20,000 (dedup in the query) |
| S11 | an order is sent twice, then summed | 200.00 for 100.00 | 100.00 (dedup before the sum) |
| S3 | one partition is behind | 19,500 of 20,000 | 20,000 (slowest partition decides) |
| S4 | a kill between saving offset and data | 30,000 of 50,000 | 50,000 (one commit for both) |
| S5 | a bug lands on one of two code paths | GMV 149% too high, alert fires | no alert |
| S7, S8 | the job writes an hour twice: after a restore, or after a late order | 130.00 for 65.00; 325.00 for 175.00 | 65.00; 175.00 (sink keyed by hour) |
| S9 | a day total is kept in a Python attribute | 65.00 for 205.00 after a restore | 205.00 (Flink state) |
| S10 | one record cannot be parsed | stuck at 400 of 999 rows | 999 + 1 dead letter |
| S13 | upstream renames the amount field | GMV 51,478.09 for 96,096.07, no error | job stops; 96,096.07 once the parser is fixed |
| S14 | upstream corrects an old order | 1,004.00 for 994.00 | 994.00 (cancel, then new order) |
| S15 | upstream adds a "paid" event | 980.00 for 1,000.00 | 1,000.00 (unknown types kept apart) |
| S16 | old and new job overlap in a deploy | 400 rows for 200 events | every event once (the second commit is refused) |
| S12 | the shop's day is not the UTC day | 75.00 for 150.00 | 150.00 (window offset −8 h) |

S1 to S5, S10 and S13 to S16 run on Kafka → ClickHouse + Iceberg with a Python landing job. The
others run on one PyFlink job that computes revenue per hour or per day. The full
table, how each test forces the failure, and what each test does not show:
[`docs/FINDINGS.md`](docs/FINDINGS.md).

About S4: the 40% loss (20,000 of 50,000) depends on where the test places the
crash. The test kills the job after 20,000 records are read. A crash at another
point loses a different share. What does not depend on the crash point is the
cause: the naive job saves its progress and writes its data in two steps, the
correct job in one.

## The baseline (Phase 1)

100,000 order events (`order_created` / `order_cancelled`, append-only; GMV = the
algebraic sum) flow through both paths. Kafka offsets are committed inside the
Iceberg snapshot, in the same commit as the data. The seam query reads one safe
watermark T and splits: Iceberg for `event_time < T`, ClickHouse for `>= T`.

| result | number |
|---|---|
| seam-combined count == independent ground truth | 100,000 == 100,000 |
| seam-combined GMV == ground truth (exact Decimal) | 10,037,799.94 == 10,037,799.94 |
| seam split at T | lake 99,341 (<T) + ClickHouse 659 (>=T) |
| survives `kill -9` of the landing job (4 hard kills) | no loss, no duplicate rows |
| pipeline suite (`make demo`) | **34 passed in 434 s** (2026-12-30) |
| Flink suite (`make flink-test`) | **13 passed** in about 4 minutes (2026-12-29) |

A crash between the Parquet write and the commit leaves a file that no snapshot
points to, and the batch is read again. It is never counted twice.

## Quickstart

```bash
make up      # start Redpanda + ClickHouse + MinIO + app (single node, all local)
make init    # create the orders topic (4 partitions) + Iceberg table
make demo    # run the pipeline suite -> 34 passed

make flink-up    # build the Flink image, start Redpanda + ClickHouse + Flink only
make flink-test  # run the Flink scenarios -> 13 passed
```

`make demo-pipeline` runs the canonical pipeline live (generate → land → seam query).
The Flink image is separate (1.66 GB) and `make up` does not build or start it.

## How it fits together

```
event-gen --> Redpanda(orders) --+--> ClickHouse (Kafka engine + MV)      [seconds fresh, >= T]
                                 |
                                 +--> Python landing job --> Parquet + Iceberg commit  [minutes, < T]
                                        offsets + watermark T stamped INTO the snapshot summary (atomic)

seam query: read latest snapshot -> T -> Iceberg(event_time < T) UNION ClickHouse(event_time >= T)

Flink scenarios (separate):
test --> Redpanda(orders, 1 partition) --> PyFlink job (1-hour or 1-day windows) --> Redpanda(output) --> ClickHouse table
```

- `src/streaming_lab/lake/landing_job.py` — manual offsets, one commit for offsets and data.
- `src/streaming_lab/lake/watermark.py` — per-partition-min safe watermark.
- `src/streaming_lab/query/seam.py` — single-T union.
- `src/streaming_lab/naive_mode/` — the 2023 dual-write path, kept unmodified as the wrong setup for S4.
- `src/streaming_lab/flink/hourly_revenue_job.py` — the Flink job for S6 to S9, S11 and S12, with one switch per scenario.
- `tests_flink/` — the Flink tests and their harness. `tests/` — everything else.

## Non-goals

No CDC upsert / mutable rows (append-only only — see [ADR-003](docs/decisions/003-why-append-only.md));
no load test (planned in [`docs/roadmap.md`](docs/roadmap.md), not done); no autoscaling, multi-region, schema registry, or
HTTP serving endpoint. One landing writer, one ClickHouse node, one MinIO node.

The Flink part is a local mini-cluster in one JVM, not a cluster: one partition,
parallelism 1, 2 to 7 orders per test. The job is cancelled, never killed. No
periodic checkpoints, no Kafka transactions. The landing job is not moved to Flink
([ADR-006](docs/decisions/006-flink-for-stateful-scenarios-only.md)). Ten more
Flink pitfalls that are not tested are listed in `docs/FINDINGS.md`.

## Decisions

Phase plan: [`docs/phases/phase-1-plan.md`](docs/phases/phase-1-plan.md)
(interface contracts) → tests. ADRs (options → choice → rejected-why → reversal trigger)
in [`docs/decisions/`](docs/decisions/).

## Provenance

In 2023 I wrote a dual-write pipeline and three PyFlink jobs and believed they were
reasonable designs. This repo keeps that code (`src/streaming_lab/naive_mode/`,
`_materials/flink-reference/`), tests where its patterns produce wrong numbers,
and builds versions that do not.
