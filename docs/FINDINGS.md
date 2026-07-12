# FINDINGS

> Numbers and raw data are filled from real test runs.
> **Every interpretation paragraph (marked TODO(Alan)) is hand-written by Alan** —
> the non-outsourceable part (portfolio overview, "人類不可外包的部分").
> A finding without a named production system it explains/challenges is not a
> finding (overview FINDINGS surprise rule).

## Phase 1 — Walking skeleton: does the mechanism hold?

Phase 1 is not where the surprising numbers live (that is Phase 2 chaos + Phase 3
load). Phase 1 establishes the baseline correctness the later phases attack.

### Raw data (from the correctness suite)

> Filled from `make demo`. See `docs/phases/phase-1-plan.md` §7 for the asserts.

| test | events | result | seam T (ms) | lake_count (<T) | ch_count (>=T) | committed batches | wall time |
|---|---|---|---|---|---|---|---|
| no_dup_no_loss | 100,000 | PASS | 1700000099828 | 99,341 | 659 | 21 | ~32s |
| crash_restart  | 100,000 | PASS | 1700000099893 | 100,000 total in lake | (seam) | 36 (across 4 SIGKILLs + final) | ~43s |
| watermark_safety | 50,000 | PASS | >0 | below-T set > 1,000 (asserted) | — | ~19s |

Full suite (`make demo`, 7 tests incl. 4 watermark unit tests): **7 passed in ~94s**.

> Note: the per-test rows are a **single-run snapshot**. Committed-batch count
> and wall time vary run-to-run with scheduling and micro-batch timing (e.g. an
> independent verifier observed 36 batches / 116s where an earlier run saw 21 / 94s);
> the *correctness* assertions (exact count/GMV, no-dup, completeness) are invariant.

Concrete seam split (canonical `make demo-pipeline`, 100k events, seed 42):
- total = 100,000; GMV = **10,037,799.94** (exact Decimal, == ground truth)
- seam at T=1700000099828: lake (<T) = 99,341 rows / 9,983,884.69; CH (>=T) = 659 rows / 53,915.25
- 99,341 + 659 = 100,000; 9,983,884.69 + 53,915.25 = 10,037,799.94 — every event counted exactly once.

GMV equality (Decimal, exact): `10037799.94` == ground truth `10037799.94`.
Lake dup check (crash_restart): total rows == distinct event_ids (asserted equal after 4 hard kills).

### What Phase 1 demonstrated (facts, no spin)

- Offsets committed inside the Iceberg snapshot summary survive `kill -9` at
  arbitrary points; recovery resumes from the last committed offset with neither
  loss nor duplicate rows.
- The seam splits on a single T taken once; combined count/GMV equals an
  independent ground truth computed straight from the generator's JSONL.

### Interpretation

> TODO(Alan): why is "no duplicate rows after N hard kills" evidence of atomicity
> specifically (not just idempotency)? Name the production system this mechanism
> mirrors (Flink Iceberg sink / Kafka Connect Iceberg sink) and state what you now
> understand about why they commit offsets into the table, not the consumer group.

### Known limitations of the Phase 1 checks (tracked, not hidden)

Writing the boundaries down is the point of a correctness lab, not an admission.

- **L1 — count/GMV equality is aggregate, not a per-event set check.** The seam
  asserts `count == ground_truth.count` and `Decimal GMV == ground_truth.gmv`,
  not row-by-row set equality across the whole seam. In principle a compensating
  pair of errors (one extra + one missing, or +x/-x GMV) could net to equal
  aggregates. Mitigations already in place: the lake side is additionally checked
  as a set below T (`test_watermark_safety`) and for `total == distinct == count`
  (no dup + completeness). A full per-event seam reconciliation is a Phase 2 item.
- **L2 — ClickHouse is at-least-once on the >=T side.** CH's Kafka engine gives
  at-least-once delivery; a duplicate and a drop in the `>= T` region could in
  theory mutually cancel in the aggregate. the seam now dedups both sides by event_id (Phase 2), so producer duplicates
  do not corrupt the reported count/GMV; storage-level dedup (compaction) remains
  roadmap (ADR-005).
- **L3 — SqlCatalog on sqlite is single-writer and concurrency-fragile.** Under
  many concurrent subprocesses + SIGKILL a fresh connection can transiently not
  see a committed table (stale WAL / rollback-recovery window); mitigated with
  `load_table_with_retry` (reopen a fresh catalog). A REST/JDBC catalog removes it
  (ADR-001 reversal trigger). A lab artifact, not a pipeline-correctness issue.

## Phase 2 — Chaos + naive comparison

Every row asserts BOTH sides: the broken/naive path is asserted to produce the
wrong number (not a silent pass), and the correct/fixed path is asserted exact.
Single-run snapshot numbers; the assertions are invariant.

### Killer table: scenario × broken/naive vs correct/fixed

| scenario | broken / naive | correct / fixed | mechanism | test |
|---|---|---|---|---|
| crash at commit point (real SIGKILL, same point both paths) | naive lake = **30,000 / 50,000 → 40% permanent loss** | correct lake = **50,000 = ground truth (0% loss)** | offset-in-snapshot vs consumer-group offset | test_chaos_crash_naive_vs_correct |
| late event (event_time 5000ms behind max) | window W=1000: seam = **ground truth − 1 (late event dropped)** | conservative W=8000: seam = **ground truth (0 dropped)** | conservative static window (monotonic T; ADR-002) | test_chaos_late_events |
| duplicate (producer retry, 2,000 dups) | storage rows = **22,000 (+10% over-count)** | **seam_query** dedups by event_id → **20,000 = ground truth** (count and GMV) | event_id dedup inside seam.py + clickhouse.py (ADR-005) | test_chaos_duplicate |
| drift (CH MV relabels cancel→create) | drift: CH GMV = **5,007,271.25 vs lake 2,010,846.21 (149% inflated), alert fires** | no drift: **0 alerts** | reconciliation job (>0.1%) | test_reconciliation_drift |
| out-of-order / partition skew | global-max watermark drops slow-partition data (**unit-proven**, test_watermark_unit) | per-partition-min watermark: reordered-arrival e2e **exact** | per-partition-min watermark | test_chaos_reorder (e2e) + test_watermark_unit; dynamic skew-induced T-safety window deferred to Phase 3 |

Diagnostic (late-event row): the landing job records `observed_max_lateness_ms`
(≥ 5000) in the snapshot summary, which exceeds W=1000 — the actionable signal that
the window is too small.

### Mutation self-checks (do the tests have teeth?)

- Watermark fix `min`→`max` (per-partition-min → global-max): `test_watermark_unit`
  goes from green to **2 failed** (test_min_across_partitions_not_max,
  test_advances_when_all_partitions_present), then reverts. The fix is load-bearing.
- Crash scenario is self-mutating: the same crash point on the naive path yields
  30,000 while correct yields 50,000 — the `correct == ground_truth` assertion has
  teeth because the fix-absent path is measured in the same test.
- Duplicate is asserted through the REAL seam_query path (not a test helper):
  removing the event_id dedup lines in seam.py / clickhouse.py makes seam count
  22,000 vs ground truth 20,000 -> the test flips red. Late / drift likewise assert
  the failure state directly (seam−1, 149% drift).

### Interpretation

> TODO(Alan): For the crash row, name the production system (Uber/Netflix ingest
> routing around transactional commit rather than dual-write) and say, in your own
> words, why 40% loss under a *single* well-placed crash is the honest cost of
> consumer-group offsets. For the drift row, tie the reconciliation job to
> Netflix's data auditor / Airbnb's data-quality checks.

## Phase 3 — Load + bottleneck (placeholder)

> k6 concurrency vs p50/p99 for ingest and seam query; before/after one fix.
> TODO(Alan): which result was unexpected, and which system's design it explains.

## Retrospective (for "if you redid it, what would change?")

> TODO(Alan): keep a running list as phases complete.
