# FINDINGS

> Every number here comes from a test run. Rows S1 to S5 were recorded on 2026-12-26
> and their tests passed again on 2026-12-29 (17 passed in 166 s, with the same figures for S4 and S5). Rows S6 to S9 were
> measured on 2026-12-29. Each section names the file it rests on.

The business question behind all of it: **what was revenue, and is the number
still right after a late order, a duplicate, a crash or a restart?** S1 to S5 ask
it of total GMV (gross merchandise value: created orders minus cancelled ones) on
the Kafka to ClickHouse + Iceberg pipeline. S6 to S9 ask it of revenue per hour on
a Flink job.

## All scenarios

"Ground truth" is the figure computed straight from the generated orders, without
going through the system under test.

| # | scenario | wrong setup | wrong number | right setup | right number | when you meet this in practice | test |
|---|---|---|---|---|---|---|---|
| S1 | late event at the seam | lateness window 1,000 ms, event is 5,000 ms late | seam count = ground truth − 1 | window 8,000 ms | = ground truth | a client that was offline sends an old event | `test_chaos_late_events` |
| S2 | producer sends 2,000 events twice | count the rows in storage | 22,000 (+10%) | seam query dedups by `event_id` | 20,000 = ground truth, count and GMV | a producer retries after a timeout | `test_chaos_duplicate` |
| S3 | events arrive out of order | one watermark from the global maximum (unit test only) | T = 9,000 where only 1,000 is safe (arithmetic on the unit-test input, not a pipeline run) | minimum over the per-partition maxima | 20,000 events with 30% moved: count and GMV = ground truth | one partition is read ahead of another | `test_watermark_unit`, `test_chaos_reorder` |
| S4 | job is killed between its two commits | offset saved first, data second | 30,000 of 50,000 rows, 40% lost for good | offset and data in one commit | 50,000 = ground truth | a job that commits Kafka offsets on its own schedule is killed by a deploy or by the kernel | `test_chaos_crash_naive_vs_correct` |
| S5 | two code paths compute the same figure | ClickHouse view counts cancellations as orders | ClickHouse GMV 5,007,271.25 vs lake 2,010,846.21 (149% higher); alert fires | both paths agree | 0 alerts | a bug fix lands on one of two pipelines | `test_reconciliation_drift` |
| S6 | order arrives after its hour was closed | Flink default: drop it | hour 0 = 150.00, ground truth 175.00, no record of the missing 25.00 | late orders go to a side output | 150.00 + 25.00 late = 175.00; the late table holds exactly that order | an hourly report is written, then a delayed order for that hour arrives | `test_s6_late_order` |
| S7 | restore from a savepoint, sink only appends | `EXACTLY_ONCE` checkpointing mode, append table | hour 2 = 130.00 (truth 65.00), hour 3 = 160.00 (truth 80.00) | sink keyed by hour | 65.00 and 80.00 | a redeploy from a savepoint taken before the last output | `test_s7_replay_after_restore` |
| S8 | allowed lateness, sink only appends | append table | hour 0 = 325.00 (rows 150.00 and 175.00; truth 175.00) | sink keyed by hour, last row wins | 175.00 | allowed lateness is switched on to fix S6 | `test_s8_allowed_lateness` |
| S9 | state kept in a Python attribute | `self.last_revenue` on the function object | previous-hour figure for the first hour after restore: empty (truth 40.00) | Flink keyed state | 40.00 | any restart of a PyFlink job that counts in `self.something` | `test_s9_python_instance_state` |

The 40% in S4 depends on where the test places the crash (after 20,000 of 50,000
records). A crash at another point loses a different share.

## S1 to S5: the Kafka to ClickHouse + Iceberg pipeline

Terms: the *lake* is the Iceberg table. The *seam query* reads one time T (the
watermark: every event older than T is in the lake) and takes events before T from
the lake and the rest from ClickHouse.

### S1 Late event at the seam

- **Mechanism.** T is the highest event time seen minus a fixed window W. An event
  older than T that has not reached the lake yet is on the lake side of the seam,
  where it is missing (`src/streaming_lab/lake/watermark.py`, ADR-002).
- **How the test forces it.** 15,000 events are landed, then one event stamped
  5,000 ms behind the maximum is produced and not landed. With W = 1,000 the seam
  count is ground truth − 1; with W = 8,000 it is exact. A third test checks that
  the snapshot records `observed_max_lateness_ms` ≥ 5,000, which is larger than W.
- **Limit.** W is set by hand. Nothing reads the recorded lateness to warn or adjust.

### S2 Producer duplicate

- **Mechanism.** A retry gives two Kafka records with the same `event_id`. Both are
  landed. The seam query groups by `event_id` on both sides (ADR-005).
- **How the test forces it.** 2,000 of 20,000 events are produced twice. Raw lake
  rows are asserted to be 22,000, the seam result 20,000 with exact GMV.
- **Limit.** The duplicates stay in storage. A reader that scans the table itself
  counts them. The dedup keeps any one copy and does not check that copies match.

### S3 Out-of-order arrival

- **Mechanism.** With several partitions, the highest event time overall can come
  from a partition that is read far ahead. Taking the minimum of the per-partition
  maxima keeps T behind the slowest partition.
- **How the test forces it.** The unit test feeds maxima of 10,000 and 2,000 with
  W = 1,000 and asserts T = 1,000. The end-to-end test moves 30% of 20,000 events
  and asserts exact count and GMV on the correct path.
- **Limit.** The wrong version exists only as a mutation of the unit test
  (`min` changed to `max` turns 2 unit tests red). No end-to-end run shows a
  global-max watermark losing data.

### S4 Crash between two commits

- **Mechanism.** The naive job saves the Kafka offset to the consumer group and
  writes the data in a separate step. Killed in between, it restarts after
  records it never wrote. The correct job puts the offsets into the same Iceberg
  commit as the data (ADR-001).
- **How the test forces it.** Both jobs kill themselves with SIGKILL after reading
  20,000 of 50,000 records; batch settings keep either from writing before that
  point (`FAULT_AFTER`, `tests/test_chaos_crash_naive_vs_correct.py`). Then each
  runs to the end. The test asserts the naive total is below ground truth and the
  correct total and distinct count equal it. The recorded run gave 30,000 and 50,000.
- **Limit.** One crash point. The opposite order (data first, offset second) would
  write rows twice instead; `naive_landing_job.py` describes it, no test runs it.

### S5 Drift between two code paths

- **Mechanism.** GMV is computed in SQL inside a ClickHouse materialized view and
  in Python on the lake side. A change to one side raises no error.
  `reconcile` compares count, GMV and distinct orders for one closed time range
  and returns an alert above 0.1% difference (`src/streaming_lab/reconcile/job.py`).
- **How the test forces it.** The view is created with cancellations relabelled as
  creations. The test asserts a GMV alert and no count alert; without the change
  it asserts no alert.
- **Limit.** A mistake made the same way on both sides does not show. Only tests
  call `reconcile`; nothing schedules it or delivers the alert.

## S6 to S9: hourly revenue on Flink

Setup shared by all four (`src/streaming_lab/flink/hourly_revenue_job.py`,
`tests_flink/conftest.py`):

- Orders are read from a one-partition Kafka topic by one PyFlink job at
  parallelism 1 (one copy of each operator), in a local mini-cluster: one JVM
  inside the test container. Flink 1.20.6, Kafka connector 3.4.0-1.20.
- The job groups orders into one-hour windows by *event time* (the time written in
  the order). A *watermark* is the job's claim "I have seen every order up to this
  time"; here it is the highest event time read so far. Flink closes an hour when
  the watermark passes its end, so in these tests an hour closes when the first
  order of the next hour is read.
- The job writes one JSON record per closed hour to an output topic. ClickHouse
  reads that topic into one table per test. "Append" is a `MergeTree` table: every
  record is a row, and a report sums the rows of an hour. "Keyed" is a
  `ReplacingMergeTree` table keyed by hour, read with `FINAL`: the record with the
  highest output-topic offset wins.
- Ground truth is the sum per hour of the orders the test sent, as exact Decimal.
- Every wait polls the sink until a named row is there. No test waits a fixed time.
- Each test sends 4 to 7 orders. These tests show what the job does in a given
  order of events. They say nothing about load.

### S6 Late order after the hour is closed

- **Mechanism.** After an hour is closed, Flink drops further orders for it and
  the job writes nothing to the sink for them. `side_output_late_data` hands them
  to a second stream instead.
- **How the test forces it.** Orders of 100.00 and 50.00 in hour 0, then one order
  in hour 1. The test waits for the hour-0 row in the sink, then sends 25.00
  stamped 00:59 and an order in hour 2, and waits for the hour-1 row. Wrong: hour 0
  stays 150.00 with one row and no late row. Right: one late row with that order's
  id and 25.00, and 150.00 + 25.00 = 175.00.
- **Limit.** The side output only records the late order. Adding it to the hourly
  figure is a second step that this repo does not build (S8 shows one way and its
  own cost). In the wrong version "no record" is checked on the sink only; Flink's
  own metrics and logs were not read.

### S7 Replay after a restore

- **Mechanism.** `CheckpointingMode.EXACTLY_ONCE` (set in all three 2023 jobs, for
  example `realtime_metrics_job.py` lines 340 to 343) makes Flink's own state
  consistent with a position in the input. It does not take back records already
  written to a sink. After a restore the job reads again from the position stored
  in the snapshot and writes those hours a second time.
- **How the test forces it.** The checkpoint interval is one hour, so the only
  snapshot is the savepoint (a snapshot taken on request) that the test takes
  after hours 0 and 1 are in the sink. Then hours 2 and 3 are written. The test
  cancels the job, restores from the savepoint and waits for hour 4. Wrong: the
  append table holds hours 0, 1, 2, 3, 2, 3, 4 and sums to 130.00 and 160.00 for
  hours 2 and 3. Right: the keyed table gives 65.00 and 80.00, and the kept rows
  for hours 2 and 3 have a higher output offset than the first ones, which shows
  the replay did happen.
- **Limit.** The failure is a clean cancel, not a kill, and the snapshot is a
  savepoint, not a periodic checkpoint. A killed job restoring from its last
  checkpoint replays for the same reason, but that was not run. The right version
  works because the replayed records are identical. Kafka transactions, the other
  common fix, were not tested. `test_savepoint_restore` is the baseline: with no
  order read between savepoint and cancel, nothing is lost or written twice.

### S8 Allowed lateness with an append sink

- **Mechanism.** `allowed_lateness` keeps a closed hour in state for extra time. A
  late order in that time makes the hour fire again with the new total. The job
  has then written two records for one hour.
- **How the test forces it.** Same orders as S6, allowed lateness one hour. Wrong:
  the append table holds 150.00 and 175.00 for hour 0 and a sum gives 325.00.
  Right: the keyed table gives 175.00.
- **Limit.** One late order, one extra firing. The keyed table is right only for
  readers that use `FINAL`; ClickHouse merges rows in the background at a time it
  chooses. An order later than the allowed lateness was not run; S6 shows the
  case with no allowed lateness.

### S9 State in a Python attribute

- **Mechanism.** The 2023 job keeps the previous window's count in
  `self.last_window_count` (`_materials/flink-reference/jobs/realtime_metrics_job.py`,
  line 34 sets it to 0, lines 48 to 51 read and update it). A savepoint holds
  Flink state. It does not hold attributes of Python objects, so a restored job
  starts with the initial value.
- **How the test forces it.** The job reports each hour with the previous hour's
  revenue. Hours 0 and 1 are written (hour 1 reports 100.00 as previous, in both
  versions). Savepoint, cancel, restore, then hour 2 is written. Wrong
  (`self.last_revenue`): previous is empty. Right (keyed state reached through
  `context.global_state()`): previous is 40.00.
- **Limit.** Only a restore was tested. With parallelism above 1 or more than one
  key, an attribute is also shared between keys on the same worker and split
  between workers. That was not run.

### Mutation checks for S6 to S9

Each right-version test was pointed at the wrong setup once and went red
(2026-12-29), then the change was reverted:

| scenario | change | result |
|---|---|---|
| S6 | right test without the side output | failed: "sink never showed the late order" |
| S7 | right test on the append table | failed: hour 2 is 130.00, expected 65.00 |
| S8 | right test on the append table | failed: rows 150.00 and 175.00 for hour 0 |
| S9 | right test with the Python attribute | failed: previous is empty, expected 40.00 |

### How the Flink tests were run

Measured on a shared 7.3 GB machine, 2026-12-29, with memory limits of 1 GiB
(Flink), 1.2 GiB (ClickHouse) and 900 MiB (Redpanda):

| measure | result |
|---|---|
| spike: S6 wrong, S6 right and the savepoint baseline, 20 runs in a row | 20 of 20 passed |
| full Flink suite (9 tests, one pytest process per file), 10 runs in a row | 10 of 10 passed |
| peak memory, the three containers summed | 1,608 MiB in the spike runs, 1,438 MiB in the full-suite runs |
| slowest test, call phase | 24.3 s at most in the 10 full-suite runs (the machine was busy); 2.6 to 11.7 s in single runs |
| one run of all 9 tests | 121 s in a single `make flink-test`; about 170 s per run in the 10-run loop (28 min 20 s) |
| Flink image size | 1.66 GB |

The JVM that PyFlink starts grew during a pytest session: 355 MB early on, 730 MB
near the end of 9 tests (14 job starts) in one process. The container reached its
1 GiB limit and began to swap; the 9 tests still passed. The cause was not investigated.
`make flink-test` therefore runs one pytest process per file.

The CI job for these tests (`flink` in `.github/workflows/ci.yml`) has not run:
it needs a push.

## Common Flink pitfalls not tested here

Background knowledge. These rows were written from memory and were not checked
against the Flink documentation or by a test in this repo.

| pitfall | what goes wrong | why it is not tested here |
|---|---|---|
| idle partition | one partition without data holds the watermark back and no window closes | the topics here have one partition. The lab's own watermark has the same gap (ADR-002, option E not built) |
| Kafka transactions and `read_committed` | an exactly-once Kafka sink writes inside transactions; a reader left at the default isolation level also sees records of transactions that are later aborted | the sink here is at-least-once without transactions |
| transaction timeout | a job that is down longer than the producer's transaction timeout loses the records of the open transaction | needs transactions and a long outage |
| operator uid | state in a savepoint is matched to operators by uid; without fixed uids a changed job may not find its state | the job sets uids and is not changed between savepoint and restore |
| state growth without TTL | state for keys that never come back is kept forever | one key, tests last seconds |
| hot key and backpressure | one key receives most records, its worker falls behind and slows the whole job and its checkpoints | parallelism 1, fewer than 10 records per test, no load test |
| processing time | windows by wall-clock time give different results when the same data is read again | every window here uses event time; a wall-clock test could not be gated on a row |
| joins with late data | a record that arrives after its partner's state was removed finds no match | the job has no join |
| restart without a checkpoint | a job started with no snapshot has empty state and begins at its configured start position | every restore here uses a savepoint |

## Mutation checks for S1 to S5 (recorded 2026-12-26)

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

## Phase 1 baseline: does the mechanism hold?

Phase 1 is not where the surprising numbers live (that is Phase 2 chaos). Phase 1
establishes the baseline correctness that Phase 2 attacks. No load test has been done.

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

The landing job has no dedup on its write path. `_commit_batch` makes one
`tbl.append` call per batch and nothing else
(`src/streaming_lab/lake/landing_job.py`). The crash-restart test counts raw lake
rows against distinct `event_id`s (`lake_dup_stats`, `tests/conftest.py`), not the
deduped seam result. If a restart had written a batch twice, the raw count would be
higher than the distinct count. Dedup at query time would hide that; this check
does not. So `total == distinct == ground truth` after 4 kills shows that offsets
and rows moved together: a batch is either in a snapshot with its offsets, or
absent and read again.

Limit of this evidence: the 4 kills land at random wall-clock times
(`tests/test_correctness_crash_restart.py`). The run does not prove that a kill
fell between the Parquet write and the catalog commit. The one deterministic
injection point (`--fault-crash-after`) fires after records are read and before any
commit.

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

## Known limitations and next steps

L1–L3 above still apply. These come from the Phase 2 code (S1 to S5); the limits of S6 to S9 are in their sections:

- **No load test.** Throughput and latency of the landing job and the seam query
  are unknown. Planned in `docs/roadmap.md` (Phase 3), not done.
- **Reconciliation is not scheduled.** Only tests call `reconcile`
  (`src/streaming_lab/reconcile/job.py`). An alert is a returned object; nothing
  delivers it to a person.
- **Duplicates stay in the lake.** Only `seam_query` and `reconcile` dedup by
  `event_id`. A reader that scans the table directly counts them. The dedup keeps
  any one copy (`any_value`) and does not check that the copies are identical.
- **The lateness window is set by hand.** `lateness_window_ms` is a fixed config
  value (1000 ms by default). `observed_max_lateness_ms` is recorded in the
  snapshot, but nothing reads it to adjust the window or to warn.
- **One quiet partition holds T for all.** There is no idle timeout
  (`src/streaming_lab/lake/watermark.py`; ADR-002 option E is not built).
- **Crash injection is exact at one point only**: after read, before commit. Kills
  during a commit depend on random timing.
