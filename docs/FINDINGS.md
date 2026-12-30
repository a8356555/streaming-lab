# FINDINGS

> Every number here comes from a test run. Rows S1, S2, S4 and S5 were recorded on
> 2026-12-26 and their tests passed again on 2026-12-29 (26 passed in 375 s,
> with other jobs on the machine) and on 2026-12-30 (40 passed in 509 s). Rows S3 and S6 to
> S12 were measured on 2026-12-29, S13 to S16 on 2026-12-30. Each section names the file it rests on.

The business question behind all of it: **what was revenue, and is the number
still right after a late order, a duplicate, a crash or a restart?** S1 to S5, S10 and S13 to S16 ask
it of total GMV (gross merchandise value: created orders minus cancelled ones) on
the Kafka to ClickHouse + Iceberg pipeline. S6 to S9, S11 and S12 ask it of
revenue per hour or per day on a Flink job.

## All scenarios

"Ground truth" is the figure computed straight from the generated orders, without
going through the system under test.

| # | scenario | wrong setup | wrong number | right setup | right number | when you meet this in practice | test |
|---|---|---|---|---|---|---|---|
| S1 | late event at the seam | lateness window 1,000 ms, event is 5,000 ms late | seam count = ground truth − 1 | window 8,000 ms | = ground truth | a client that was offline sends an old event | `test_chaos_late_events` |
| S2 | producer sends 2,000 events twice | count the rows in storage | 22,000 (+10%) | seam query dedups by `event_id` | 20,000 = ground truth, count and GMV | a producer retries after a timeout | `test_chaos_duplicate` |
| S3 | one partition is behind the others | one watermark from the global maximum | seam count 19,500 of 20,000; GMV 1,969,351.99 (truth 2,025,544.45) | minimum over the per-partition maxima | 20,000 and 2,025,544.45 = ground truth | one partition is read ahead of another | `test_chaos_reorder`, `test_watermark_unit` |
| S4 | job is killed between its two commits | offset saved first, data second | 30,000 of 50,000 rows, 40% lost for good | offset and data in one commit | 50,000 = ground truth | a job that commits Kafka offsets on its own schedule is killed by a deploy or by the kernel | `test_chaos_crash_naive_vs_correct` |
| S5 | two code paths compute the same figure | ClickHouse view counts cancellations as orders | ClickHouse GMV 5,007,271.25 vs lake 2,010,846.21 (149% higher); alert fires | both paths agree | 0 alerts | a bug fix lands on one of two pipelines | `test_reconciliation_drift` |
| S6 | order arrives after its hour was closed | Flink default: drop it | hour 0 = 150.00, ground truth 175.00, no record of the missing 25.00 | late orders go to a side output | 150.00 + 25.00 late = 175.00; the late table holds exactly that order | an hourly report is written, then a delayed order for that hour arrives | `test_s6_late_order` |
| S7 | restore from a savepoint, sink only appends | `EXACTLY_ONCE` checkpointing mode, append table | hour 2 = 130.00 (truth 65.00), hour 3 = 160.00 (truth 80.00) | sink keyed by hour | 65.00 and 80.00 | a redeploy from a savepoint taken before the last output | `test_s7_replay_after_restore` |
| S8 | allowed lateness, sink only appends | append table | hour 0 = 325.00 (rows 150.00 and 175.00; truth 175.00) | sink keyed by hour, last row wins | 175.00 | allowed lateness is switched on to fix S6 | `test_s8_allowed_lateness` |
| S9 | state kept in a Python attribute | `self.last_total` on the function object | day total in the first hour after a restore = 65.00 (truth 205.00) | Flink keyed state | 205.00 | any restart of a PyFlink job that counts in `self.something` | `test_s9_python_instance_state` |
| S10 | one record cannot be parsed | no error handling around the parser | 400 of 999 good rows after three runs; stored offset stays at 400 | the record goes to a dead-letter topic | 999 rows and GMV = ground truth; one dead letter (partition 0, offset 400, reason) | a producer writes `N/A` into the amount field | `test_s10_poison_message` |
| S11 | the same order arrives twice inside an hour | sum every record | hour 0 = 200.00 (truth 100.00) | dedup by `event_id` inside the window function | 100.00 | a producer retries, and the job sums before anything dedups | `test_s11_duplicate_in_window` |
| S12 | the shop's day is not the UTC day | one-day window without an offset | 15 Nov = 75.00 (truth 150.00); 100.00 is reported on 14 Nov | window offset of −8 h | 15 Nov = 150.00, 16 Nov = 25.00 | a daily report for a shop in Taipei (UTC+8) | `test_s12_day_boundary` |
| S13 | upstream renames the field `amount` halfway | ClickHouse fills in 0; the landing job accepts any number of dead letters (S10) | 1,000 rows (right), GMV 51,478.09 (truth 96,096.07), no error; after the parser is fixed the lake still has 500 rows | the job stops at more than 10 dead letters in a batch; ClickHouse keeps rows without an amount apart | stops with 400 rows and stored offset 400; after the parser is fixed 1,000 rows and 96,096.07 in the lake | another team renames or drops a field without telling you | `test_s13_renamed_field` |
| S14 | upstream corrects an old order from 10.00 to 4.00 | send the order again with a new `event_id` | 1,004.00 (truth 994.00) | cancel the old amount, then create the new one | 994.00 | a price is corrected after the order was sent | `test_s14_corrected_order` |
| S15 | upstream adds the event type `order_paid` | ClickHouse stores any type; the GMV query subtracts whatever is not `order_created` | 5 of 100 orders paid: ClickHouse GMV 950.00, seam 980.00 (truth 1,000.00) | only the known types enter the orders table; others are kept apart | 1,000.00; 5 rejected rows and 5 dead letters | another team adds a status to a topic you read | `test_s15_new_event_type` |
| S16 | old and new landing job run at the same time | a refused commit is tried again on the newest table | 400 rows for 200 events, GMV doubled | a refused commit stops the job | every event once | a deploy starts the new job before the old one has stopped | `test_s16_two_landing_jobs` |

The 40% in S4 depends on where the test places the crash (after 20,000 of 50,000
records). A crash at another point loses a different share.

## S1 to S5, S10 and S13 to S16: the Kafka to ClickHouse + Iceberg pipeline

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
- **How the test forces it.** The test chooses the partition of each of 20,000 orders.
  It lands 19,500. The last 500 orders of partition 1 are produced after the landing
  job has stopped, so ClickHouse has them and the lake does not. Wrong
  (`watermark_global_max` in `src/streaming_lab/config.py`): T has passed all 500, the
  seam looks for them in the lake, and the count is 19,500. GMV is short by exactly
  the sum of those 500 orders. Right: T stays below them, count and GMV are exact. A
  second test moves 30% of 20,000 events to the end and asserts exact count and GMV.
- **Limit.** The wrong number is temporary: the test lands the 500 orders afterwards
  and the count is 20,000 again. A report read before that is wrong and raises no
  error. The skew is placed by hand; no test makes a consumer fall behind by itself.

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
- **Limit.** A mistake made the same way on both sides does not show. If a producer
  starts to send cents where it sent dollars, no alert fires, because both paths are
  wrong alike. S13 measures such a case. Only tests call `reconcile`; nothing schedules it or delivers the alert.

### S10 Poison message

- **Mechanism.** A poison message is a record that makes the job fail each time it is
  read. Without error handling, `OrderEvent.from_json` raises before the batch commits.
  The stored offset stays in front of the record, so a restart reads it again. All
  orders behind it wait. 10x Banking described this in 2021: "Everything was blocked
  and our system couldn't process anything."
  ([source](https://www.10xbanking.com/engineering/bulletproofing-kafka-and-avoiding-the-poison-pill),
  read 2026-12-29).
- **How the test forces it.** 1,000 orders in one partition, batches of 100, the amount
  at offset 400 is `N/A`. Wrong: three runs raise, the lake holds 400 rows, the stored
  offset is 400. Right (`dead_letter_topic` is set): 999 rows, the same ids and GMV as
  the ground truth over the good orders, and one dead letter. It holds the original
  bytes; partition 0, offset 400 and the reason are in its headers. Four more cases
  check that the stored offset moves past a skipped record: the last record of a
  batch, a first batch and a last batch of only bad records, and one bad record alone
  at the end of the topic. These cases raise the limit that S13 added to 100.
- **Limit.** This fix alone hides S13: when upstream changes the format, every new order
  becomes a dead letter, the stored offset moves past it and the job looks healthy. Since
  S13 the job stops at more than 10 dead letters in one batch.
  The dead letter and the commit are two steps. The job stores the dead
  letter first. If it dies before the commit, the next run writes the same dead letter
  again; a test makes the commit fail once and finds two dead letters and 999 correct
  rows. A reader of that topic can dedup by source partition and offset.
  Only parse errors are caught. An amount that parses but does not fit the table, such
  as `1.234` or `NaN`, still fails at the commit and blocks the job as before; this was
  seen in a hand run and has no test. A skipped record is missing from revenue until
  someone repairs it, and nothing here reads the dead-letter topic or raises an alert.
  ClickHouse reads orders by its own path, which this test does not cover. In a hand run
  with `docker/clickhouse/init.sql`, a record with `N/A` as amount and a record that is
  not JSON each became an empty row with amount 0 and the date 1970. Since S13 both go
  to the table of rejected rows.

### S13 Renamed field

- **Mechanism.** Upstream renames `amount` to `total_amount`. To this pipeline the amount is
  missing. ClickHouse fills a missing field with the default of its type, which is 0. The
  landing job cannot parse the record, and with the dead-letter topic of S10 it skips it.
  Neither path raises an error. One bad record is a problem of that record; many in one
  batch are a problem of the format, and skipping them is wrong.
- **How the test forces it.** 1,000 orders in one partition, batches of 200, renamed from
  offset 500 on. Wrong (queue column without `Nullable`, limit raised to 1,000): the seam
  gives 1,000 rows and GMV 51,478.09, which is the GMV of the first 500. 500 dead letters,
  stored offset 1,000. `reconcile` alerts on the counts (1,000 and 500 rows), not on GMV,
  because both sides miss the same money. Then the parser is changed to accept both names.
  A restart reads nothing and the lake stays at 500 rows.
  Right (`max_dead_letters_per_batch`, default 10): the third batch holds 100 good and 100
  renamed orders. The job raises at the 11th unreadable record and names the count, the
  limit and the reason (`KeyError: 'amount'`). The lake has 400 rows, the stored offset is
  400, the dead-letter topic is empty. A second start stops at the same place. After the
  same change to the parser, a restart lands 1,000 rows with the ids and GMV of the ground truth.
  ClickHouse: the queue column is `Nullable` and the view takes only rows with an amount.
  The orders table holds 500 rows, `<table>_rejected` the ids of the other 500.
- **Limit.** The job stops for good orders too, until someone acts. Nothing delivers the
  error to a person.
  With little traffic, a batch closes by time (2 s by default) before it holds 11 bad
  records. Small batches can stay under the limit and drain into the dead-letter topic slowly.
  With the ClickHouse fix but no limit in the landing job, both sides have the same 500
  rows and `reconcile` raises no alert at all; a test shows this. The ClickHouse fix
  removes the count alert of the wrong setup.
  ClickHouse does not read its rejected rows again. Right after the repair the seam gives
  598 rows and 65,017.57. It is exact once T has passed those orders, because the lake
  has them; a test sends one later order to show it.
  The repair works because the amount is still in the record under another name. If the
  field is dropped, the amount is not in Kafka, and upstream has to send it again.
  Only a missing amount is kept out of ClickHouse. Another missing field still gets a
  default there; this was not run. `init.sql` runs on the first start only: a stack from before
  this change needs `make down` and `make up`, which deletes its data.

### S14 Corrected order

- **Mechanism.** Rows are never updated (ADR-003), so a correction is one more record. Sent
  with a new `event_id` it is one more order. Sent with the same `event_id` it looks like a
  duplicate (S2), and the dedup keeps any one of the two. A cancellation of the old amount
  followed by a new order gives the right sum. This already worked; nothing in `src` changed.
- **How the test forces it.** 100 orders of 10.00 are landed, then order 5 is corrected to
  4.00 in three ways. New `event_id`: 1,004.00. Same `event_id`: lake and ClickHouse each
  store 4.00 and 10.00 under one id, and the seam gives 994.00 or 1,000.00. The answer
  differed between runs, so the test asserts the two stored amounts and accepts both sums.
  Cancellation plus new order: 994.00 = ground truth.
- **Limit.** If upstream edits its database and sends no event, this pipeline cannot know.
  Only a comparison with the source finds it. That is not built. Nothing checks that a
  record sent again with the same `event_id` has the same content. The correction
  carries the time of the old order and is landed before the query. Until it is landed, it
  is a late event (S1).

### S15 New event type

- **Mechanism.** The GMV query adds `order_created` and subtracts everything else. That was
  right as long as cancellations were the only other type. A payment event repeats the
  amount of its order, so the order and its payment add up to 0. This was a bug of this repo:
  ClickHouse took any type until S15. The landing job already refused unknown types.
- **How the test forces it.** 100 orders of 10.00, then `order_paid` for the last 5. Wrong
  (`any_event_type` in `create_pipeline`): ClickHouse holds 105 rows and a GMV of 950.00. The
  seam gives 980.00. It takes events before T from the lake, which has no payments, so only
  the two newest payments are subtracted. `reconcile` alerts on count and GMV. Right: the
  view takes only the two known types. Seam and truth are 1,000.00, 5 rows are in
  `<table>_rejected`, 5 records in the dead-letter topic, and there is no alert. In a hand run
  with `docker/clickhouse/init.sql` on a new stack, a payment, a record without a type, a
  record with `N/A` as amount and a line that is not JSON all went to the rejected rows; no
  test covers that file.
- **Limit.** The wrong number in the seam moves with T and disappears once T has passed the
  payments, so a later look at the same day shows nothing. If the new type is common, the landing
  job stops at the 11th in a batch (S13), and someone has to add the type to
  `EVENT_TYPES` or drop it on purpose. `init.sql` has its own copy of the list, and as
  in S13 a stack from before this change keeps the old view until `make down` and `make up`.
  Nothing reads the rejected rows or raises an alert.

### S16 Two landing jobs at once

- **Mechanism.** Both jobs read their offsets from the same snapshot and then read the same
  records. Kafka does not prevent this: the job assigns its partitions itself, so the consumer
  group shares nothing out. Iceberg does. A commit names the snapshot it builds on, and the
  catalog refuses it when that is no longer the current one. The data and the offsets are
  in one commit (S4), so the refused job has changed neither. This already worked; nothing
  in `src` changed. Retrying on the newest table breaks it, because the batch was read from the old offsets.
- **How the test forces it.** Two jobs are created before either commits, then each runs one
  batch of the same 200 events. Wrong (a subclass in the test that reloads the table and
  appends again): 400 rows, 200 ids, GMV 38,970.66 for 19,485.33. Right: the second job
  raises `CommitFailedException` ("branch main has changed"), the stored offsets are those of
  the first, and the next start lands the following events. All 600 events are there once.
- **Limit.** Both jobs run one after the other in one process, with pyiceberg 0.8.1 and a
  sqlite catalog. Two containers and a deploy tool were not run. Which job stops depends on
  timing, and it can be the new one. The refused job may already have written its bad records to the
  dead-letter topic, so they are there twice (S10). The seam query hides the wrong
  number, because it dedups by `event_id` (S2); a reader of the table itself sees it.

## S6 to S9, S11 and S12: revenue per hour or day on Flink

Setup shared by all six (`src/streaming_lab/flink/hourly_revenue_job.py`,
`tests_flink/conftest.py`):

- Orders are read from a one-partition Kafka topic by one PyFlink job at
  parallelism 1 (one copy of each operator), in a local mini-cluster: one JVM
  inside the test container. Flink 1.20.6, Kafka connector 3.4.0-1.20.
- The job groups orders into one-hour windows (S12: one-day windows) by *event time* (the time written in
  the order). A *watermark* is the job's claim "I have seen every order up to this
  time"; here it is the highest event time read so far. Flink closes an hour when
  the watermark passes its end, so in these tests an hour closes when the first
  order of the next hour is read.
- The job writes one JSON record per closed hour to an output topic. ClickHouse
  reads that topic into one table per test. "Append" is a `MergeTree` table: every
  record is a row, and a report sums the rows of an hour. "Keyed" is a
  `ReplacingMergeTree` table keyed by hour, read with `FINAL`: the record with the
  highest output-topic offset wins.
- Ground truth is the sum per hour (S12: per day in Taipei) of the orders the test
  sent, as exact Decimal.
- Every wait polls the sink until a named row is there. No test waits a fixed time.
- Each test sends 2 to 7 orders. These tests show what the job does in a given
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
  in the snapshot and writes those hours a second time. From a Netflix talk in
  2020: "Every time your app restarts, you're going to produce duplicates."
  ([source](https://www.infoq.com/presentations/netflix-event-stream-flink/), read
  2026-12-29).
- **Same cause, not run here.** Re-running the job from the earliest offset into an
  append table doubles every hour for the same reason.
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
  works because the replayed records are identical. Kafka transactions, another
  fix, were not tested. `test_savepoint_restore` is the baseline: with no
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
- **How the test forces it.** The job reports each hour with the shop's revenue since
  midnight. Hours 0 and 1 are written (100.00 and 40.00; the day total is 140.00 in
  both versions). Savepoint, cancel, restore, then hour 2 is written with 65.00. Wrong
  (`self.last_total`): the day total is 65.00, only the hour closed since the restore. Right
  (keyed state reached through `context.global_state()`): 205.00. The right test also
  checks that the total starts again at 0 on the next shop day.
- **Limit.** The total was not run together with allowed lateness (S8). From the code,
  an hour that fires twice would be added twice. Only a restore was tested. With
  parallelism above 1 or more than one key, an attribute is also shared between keys
  on the same worker and split between workers. That was not run.

### S11 Duplicate order inside a window

- **Mechanism.** Two copies of one order fall into the same hour and the job adds both.
  The sink then holds one sum per hour and no `event_id`. The query-time dedup of S2
  cannot repair this, because it needs the single orders. The dedup has to happen
  before the sum. Zalando reported in 2026 a duplicate rate of about 0.2% by event id
  in the output stream of an ad-event pipeline
  ([source](https://engineering.zalando.com/posts/2026/07/migrating-ad-event-processing-to-flink.html),
  read 2026-12-29).
- **How the test forces it.** One order of 100.00 at 0:10 is sent twice with the same
  `event_id`, then an order at 1:05 closes the hour. The ground truth counts the order
  once. Wrong: 200.00. Right (`dedup_event_id`): 100.00. Both tests check that the sink
  has one row for the hour with an empty `event_id`.
- **Limit.** The dedup sees one window only. A copy that arrives after the hour closed
  is handled as a late order (S6), not as a duplicate. The window keeps every order of
  the hour until it closes, so memory grows with the orders per hour; this was not
  measured.

### S12 Day boundary

- **Mechanism.** A one-day window without an offset starts at 00:00 UTC. In Taipei
  (UTC+8) that is 08:00, so orders before 08:00 are reported on the day before.
- **How the test forces it.** Orders of 100.00 at 07:00 and 50.00 at 09:00 on
  15 November 2023, and 25.00 at 02:00 on 16 November, all Taipei time. A fourth order
  on 17 November closes the second day. Wrong: 14 November holds 100.00 and
  15 November 75.00. Right (`window_offset_ms` of −8 hours): 15 November holds 150.00
  and 16 November 25.00. The ground truth takes each order's date from Python's
  `timezone(timedelta(hours=8))`, not from the job's offset.
- **Limit.** One fixed offset is right for Taipei, which has no daylight saving time.
  In a zone that changes its clocks, the offset is wrong for part of the year, and the
  days of the change have 23 or 25 hours.

### Mutation checks for S3 and S6 to S16

Each right-version test was run once with the fix removed and went red
(2026-12-29; S13 to S16 and the S10 offset row 2026-12-30), then the change was reverted:

| scenario | change | result |
|---|---|---|
| S3 | right test with the global-maximum watermark | failed: T is above the orders that are behind; seam count 19,500, expected 20,000 |
| S6 | right test without the side output | failed: "sink never showed the late order" |
| S7 | right test on the append table | failed: hour 2 is 130.00, expected 65.00 |
| S8 | right test on the append table | failed: rows 150.00 and 175.00 for hour 0 |
| S9 | right test with the Python attribute | failed: day total is 65.00, expected 205.00 |
| S10 | right test without the dead-letter topic | failed: `InvalidOperation` from the parser |
| S10 | stored offset taken from the good records only | 3 of the 4 offset cases failed, for example with stored offset 900, expected 1,000. The case with a bad first batch passed, because later batches move the offset |
| S11 | right test without the dedup | failed: hour 0 is 200.00, expected 100.00 |
| S12 | right test without the window offset | failed: 14 November 100.00 and 15 November 75.00 |
| S13 | landing job without the limit | failed: no error raised |
| S13 | dead letters sent while reading, not at commit | failed: 22 dead letters after two stopped runs, expected 0 |
| S13 | ClickHouse queue column without `Nullable` | failed: 1,000 rows in the orders table, expected 500 |
| S13 | ClickHouse view without the filter on `amount` | failed: 0 rows in the orders table, expected 500; ClickHouse cannot store NULL there and repeats the block |
| S14 | right test without the cancellation | failed: 1,004.00, expected 994.00 |
| S14 | cancellations not subtracted in the seam query | failed: 1,004.00, expected 994.00 |
| S15 | ClickHouse view without the filter on the type | failed: 0 rejected rows, expected 5 |
| S15 | rejected rows only for a missing amount | failed: 0 rejected rows, expected 5 |
| S15 | only the orders view without the filter | failed: 105 rows in the orders table, expected 100 |
| S16 | landing job appends again after a refused commit | failed: no error raised |

### How the Flink tests were run

Measured on a shared 7.3 GB machine, 2026-12-29, with memory limits of 1 GiB
(Flink), 1.2 GiB (ClickHouse) and 900 MiB (Redpanda):

| measure | result |
|---|---|
| spike: S6 wrong, S6 right and the savepoint baseline, 20 runs in a row | 20 of 20 passed |
| Flink suite before S11 and S12 (9 tests, one pytest process per file), 10 runs in a row | 10 of 10 passed |
| peak memory, the three containers summed | 1,608 MiB in the spike runs, 1,438 MiB in the full-suite runs |
| slowest test, call phase | 24.3 s at most in the 10 full-suite runs (the machine was busy); 2.6 to 11.7 s in single runs |
| one run of those 9 tests | 121 s in a single `make flink-test`; about 170 s per run in the 10-run loop (28 min 20 s) |
| one run of all 13 tests | 250 s in a single `make flink-test`, with other jobs using most of the memory |
| Flink image size | 1.66 GB |

The JVM that PyFlink starts grew during a pytest session: 355 MB early on, 730 MB
near the end of 9 tests (14 job starts) in one process. The container reached its
1 GiB limit and began to swap; the 9 tests still passed. The cause was not investigated.
`make flink-test` therefore runs one pytest process per file.

The CI job for these tests (`flink` in `.github/workflows/ci.yml`) passed on
GitHub on 2026-12-29 for commit 230d2e9, in 4 min 17 s. CI passed again on 2026-12-30 for
commit dc0d973, which has S1 to S14. S15 and S16 have not run there yet.

## Other Flink pitfalls, not tested here

Background knowledge. Except for the quoted accounts, these rows were written from
memory and were not checked against the Flink documentation or by a test in this repo.

| pitfall | what goes wrong | why it is not tested here |
|---|---|---|
| quiet source or idle partition | the watermark moves only when an order is read. With one partition, the last hour stays open until the next order arrives. With several, one partition without data holds back all windows | every test sends a later order that closes the hour. The lab's own watermark has the same gap (ADR-002, option E not built) |
| poison message in the Flink job | `json.loads` in the timestamp assigner (`OrderEventTime`) has no error handling, the same hazard as S10: a malformed record fails the job, and a restart from the same position reads it again. `N/A` as amount passes there and fails later, in the window function | S10 runs on the landing job only |
| Kafka transactions and `read_committed` | an exactly-once Kafka sink writes inside transactions; a reader at isolation level `read_uncommitted` also sees records of transactions that are later aborted. That level is the default of the Java consumer; librdkafka, which ClickHouse uses, defaults to `read_committed` (both from memory, not checked) | the sink here is at-least-once without transactions |
| transaction timeout | a job that is down longer than the producer's transaction timeout loses the records of the open transaction | needs transactions and a long outage |
| operator uid | state in a savepoint is matched to operators by uid; without fixed uids a changed job may not find its state | the job sets uids and is not changed between savepoint and restore |
| state growth without TTL | state for keys that never come back is kept forever. Netflix, 2020: "Having a state grow unboundedly can crash your app." ([source](https://www.infoq.com/presentations/netflix-event-stream-flink/)). Zalando, 2026: an expiration queue grew to about 70 million entries ([source](https://engineering.zalando.com/posts/2026/07/migrating-ad-event-processing-to-flink.html)). Both read 2026-12-29 | one key, tests last seconds |
| hot key and backpressure | one key receives most records, its worker falls behind and slows the whole job and its checkpoints | parallelism 1, fewer than 10 records per test, no load test |
| processing time | windows by wall-clock time give different results when the same data is read again | every window here uses event time; a wall-clock test could not be gated on a row |
| joins with late data | a record that arrives after its partner's state was removed finds no match | the job has no join |
| restart without a checkpoint | a job started with no snapshot has empty state and begins at its configured start position | every restore here uses a savepoint |

## Mutation checks for S1 to S5 (recorded 2026-12-26, S2 and S3 repeated 2026-12-29)

- Watermark fix `min`→`max` (per-partition-min → global-max): **3 failed**, two in
  `test_watermark_unit` (test_min_across_partitions_not_max,
  test_advances_when_all_partitions_present) and the right version of S3 in
  `test_chaos_reorder`.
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

L1–L3 above still apply. These come from the Phase 2 code (S1 to S5); the limits of S6 to S16 are in their sections:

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
