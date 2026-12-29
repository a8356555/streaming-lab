# streaming-lab

[![correctness-suite](https://github.com/a8356555/streaming-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/a8356555/streaming-lab/actions/workflows/ci.yml)

**The question: what was revenue, and is the number still right after a late order,
a duplicate, a crash or a restart?**

This repo runs order events through two small pipelines. For nine failure
scenarios it compares a wrong setup with a right setup. Tests assert the wrong
number for eight of them; for S3 only the watermark formula is unit-tested, no
pipeline run shows the loss. The right number is checked against a ground truth
computed straight from the generated orders, as an exact Decimal (S5: no alert).

| # | what happens | wrong setup gives | right setup gives |
|---|---|---|---|
| S1 | an event arrives 5,000 ms late | count = ground truth − 1 | ground truth (wider lateness window) |
| S2 | a producer sends 2,000 events twice | 22,000 rows (+10%) | 20,000 (dedup by `event_id` at query time) |
| S3 | events arrive out of order | a watermark that is too far ahead (unit test only) | exact count and GMV |
| S4 | the job is killed between saving its offset and writing the data | 30,000 of 50,000 rows | 50,000 (offset and data in one commit) |
| S5 | a bug lands on one of two code paths | GMV 149% too high, reconciliation alerts | no alert |
| S6 | an order arrives after its hour was closed | hour = 150.00, truth 175.00, nothing records the gap | 150.00 + 25.00 in a late-orders table |
| S7 | a Flink job is restored from a savepoint | two hours counted twice: 130.00 for 65.00 | 65.00 (sink keyed by hour) |
| S8 | allowed lateness with an append-only sink | hour shown twice: 325.00 for 175.00 | 175.00 (sink keyed by hour) |
| S9 | state kept in a Python attribute | previous-hour figure empty after restore | 40.00 (Flink keyed state) |

S1 to S5 run on Kafka → ClickHouse + Iceberg with a Python landing job. S6 to S9 run
on one PyFlink job that computes revenue per hour. The full table, how each test
forces the failure, and what each test does not show:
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
| pipeline suite (`make demo`) | **17 passed in 166 s** (2026-12-29) |
| Flink suite (`make flink-test`) | **9 passed** in about 2 minutes (2026-12-29) |

A crash between the Parquet write and the commit leaves a file that no snapshot
points to, and the batch is read again. It is never counted twice.

## Quickstart

```bash
make up      # start Redpanda + ClickHouse + MinIO + app (single node, all local)
make init    # create the orders topic (4 partitions) + Iceberg table
make demo    # run the pipeline suite -> 17 passed

make flink-up    # build the Flink image, start Redpanda + ClickHouse + Flink only
make flink-test  # run the Flink scenarios -> 9 passed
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
test --> Redpanda(orders, 1 partition) --> PyFlink job (1-hour windows) --> Redpanda(output) --> ClickHouse table
```

- `src/streaming_lab/lake/landing_job.py` — manual offsets, one commit for offsets and data.
- `src/streaming_lab/lake/watermark.py` — per-partition-min safe watermark.
- `src/streaming_lab/query/seam.py` — single-T union.
- `src/streaming_lab/naive_mode/` — the 2023 dual-write path, kept unmodified as the wrong setup for S4.
- `src/streaming_lab/flink/hourly_revenue_job.py` — the Flink job for S6 to S9, with one switch per scenario.
- `tests_flink/` — the Flink tests and their harness. `tests/` — everything else.

## Non-goals

No CDC upsert / mutable rows (append-only only — see [ADR-003](docs/decisions/003-why-append-only.md));
no load test (planned in [`docs/roadmap.md`](docs/roadmap.md), not done); no autoscaling, multi-region, schema registry, or
HTTP serving endpoint. One landing writer, one ClickHouse node, one MinIO node.

The Flink part is a local mini-cluster in one JVM, not a cluster: one partition,
parallelism 1, 4 to 7 orders per test. The job is cancelled, never killed. No
periodic checkpoints, no Kafka transactions. The landing job is not moved to Flink
([ADR-006](docs/decisions/006-flink-for-stateful-scenarios-only.md)). Nine common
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
