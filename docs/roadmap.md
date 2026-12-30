# Roadmap (not yet built — kept out of the README per "no aspirational README")

## Phase 2 — Attack it — DONE (see docs/phases/phase-2-plan.md, docs/FINDINGS.md)

Delivered: reusable chaos injectors, naive-vs-correct crash (40% vs 0% loss),
late-event drop→conservative-T fix, producer-duplicate dedup, reconciliation +
drift alert (149% GMV). Remaining below is Phase 3+.

### Original Phase 2 scope (for reference)

Chaos suite, one pytest per scenario, reusable injectors (also the future
data-agent eval ground truth):
- Late events (old event_time, arrives late) → exercise conservative-window fix / seam loss.
- Duplicate events (producer retry) → dedup behaviour.
- Out-of-order (cross-partition skew).
- Commit-time kill, multi-point injection (extends Phase 1's crash test).
- Drift injection: change only the CH-side MV logic (bugfix-one-side simulation).

Naive-mode comparison (one flag): dual-write via `naive_mode/hybrid_source_of_truth`
+ consumer-group offsets, run the same chaos suite → show it break. FINDINGS killer
table: scenario × naive/correct × error rate.

Reconciliation job: daily D-2 window, compare CH vs Iceberg core metrics, alert at
>0.1%; pair with drift injection to show the curve jump on the injection day.

## Flink scenarios S6 to S9 — DONE (2026-12-29, see docs/FINDINGS.md, ADR-006)

Delivered: one PyFlink job for revenue per hour, one test harness, four scenarios
with a wrong and a right version each (late order, replay after restore, allowed
lateness with an append sink, state in a Python attribute), mutation checks, a
separate image and CI job. The CI job passed on 2026-12-29 for commit
230d2e9.

Not built, in rough order of value:
- A real kill instead of a cancel, restoring from a periodic checkpoint. Needs a
  way to gate a test on "checkpoint N is complete".
- A Kafka sink with transactions and a reader with `read_committed`, as the
  second fix for S7.
- A quiet source or an idle partition, and the watermark.
- The other rows of "Other Flink pitfalls, not tested here" in FINDINGS.
- Find out why the JVM started by PyFlink grows with every job start.

## Scenarios S10 to S12, stronger S3 and S9 — DONE (2026-12-29, see docs/FINDINGS.md)

Delivered: a dead-letter topic for the landing job (S10), dedup inside the window
(S11), a day boundary in the shop's time zone (S12), a wrong seam count for S3 on the
real pipeline, and S9 as a wrong amount of money instead of an empty field. CI passed
on 2026-12-30 for commit cc7af6b, which has all of them.

Not built:
- A check that a parsed order fits the lake table. An amount of `1.234` or `NaN` still
  blocks the landing job (FINDINGS, S10).
- A dead-letter path in the Flink job, and a reader or an alert for the dead-letter topic.
- Days in a zone with daylight saving time (S12).

## Scenarios S13 and S14 — DONE (2026-12-30, see docs/FINDINGS.md)

Delivered: a limit on dead letters per batch in the landing job, a ClickHouse table for
rows without an amount (S13), and tests for three ways to correct an old order (S14). CI
passed on 2026-12-30 for commit dc0d973, which has both.

Not built:
- A limit over time. Small batches can stay under the limit per batch (S13).
- A way to read the rejected rows into ClickHouse again (S13).
- A comparison with the source, for a change that upstream makes without an event (S14).

## Scenarios S15 and S16 — DONE (2026-12-30, see docs/FINDINGS.md)

Delivered: ClickHouse keeps unknown event types out of the orders table (S15, a bug of this
repo), and a test for two landing jobs at the same time (S16). CI passed on
2026-12-30 for commit ce7d98c, which has both.

Not built:
- A real deploy with two containers (S16).

## Phase 3 — Load + FINDINGS + de-marketized README

- k6 load test of the ingest gateway and the seam query; concurrency vs p50/p99;
  find a bottleneck, fix one round, before/after chart.
- Hero artifact (README first screen): split-screen GIF — same events in, naive
  GMV drifts from ground truth after chaos while correct-mode reconciliation stays
  flat. asciinema→gif or matplotlib animation.

## Backlog (explicitly not this round)

CDC upsert / mutable seam (Paimon, equality-deletes, temporal join); schema
registry; autoscaling; multi-region; REST/JDBC Iceberg catalog; HTTP /gmv endpoint
with caching for high-QPS serving. Moving the landing job to Flink (ADR-006 keeps it in Python).
