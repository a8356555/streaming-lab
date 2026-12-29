# ADR-004: Landing job — pure-Python micro-batch consumer vs Flink/Connect/Spark

> Status: **ACCEPTED** — ratified by Alan 2026-07-11

## Context

Something must move events from Redpanda into Iceberg and commit offsets+T
atomically. The heavyweight streaming frameworks do this for you; the question is
whether pulling one in is worth it for this lab, whose point is to *understand and
demonstrate* the atomic-commit mechanism, not to hide it.

## Options

| Option | For | Against |
|---|---|---|
| **A. Pure-Python consumer + pyiceberg (chosen default)** | fewest components; the offset-in-snapshot mechanism is written explicitly and is *readable* — the whole teaching value; trivial to SIGKILL for the crash test | hand-rolled; no built-in backpressure/scaling; single writer |
| B. Kafka Connect Iceberg sink | lightest managed option; production-grade | the atomic-commit mechanism is hidden inside the connector — the exact thing we want to show is a black box |
| C. Spark Structured Streaming | mature Iceberg integration; scales | a JVM cluster to move two event types; heavy for a walking skeleton |
| D. Flink | built for stateful streaming (event-time windows, keyed state, savepoints). How its Iceberg sink stores progress was not checked for this repo, so no claim is made about it | 航母送外賣 (aircraft carrier to deliver takeout) for append-only ingest with no stateful windows; the 2023 Flink jobs are kept as reference (`_materials/flink-reference/`) |

## Recommendation (proposal only)

Default to **A**. The repo's value is showing *how* exactly-once ingest works, so
implementing offset-in-snapshot by hand in one file is the feature, not a
shortcut. B/C/D are the production answers.

## Decision

**Option A — pure-Python micro-batch consumer + pyiceberg** (ratified by Alan 2026-07-11).

- **What the code does.** One process in one file
  (`src/streaming_lab/lake/landing_job.py`): poll, buffer up to 5,000 events or
  2 seconds (`src/streaming_lab/config.py`), make one `tbl.append` that carries the
  offsets, repeat.
- **Why it fits.** The subject of the repo is the commit itself. Here the commit is
  one visible call that tests can aim at. The crash test kills the process at a
  chosen read count (`--fault-crash-after`), and the naive job follows the same
  loop with only the commit order changed
  (`src/streaming_lab/naive_mode/naive_landing_job.py`), so the two paths differ
  in the one thing under test.
- **Cost.** What a framework would supply is absent: no backpressure, no parallel
  writers, no rebalance handling (partitions are assigned by hand from
  `num_partitions`), and a failed commit is not caught: the exception ends the process and the next
  start resumes from the last snapshot. No load test has been run,
  so the throughput of this job is unknown.

## Reversal trigger

Reach for D (Flink) the moment the workload needs real stateful streaming
(event-time windows, dual-stream joins, CEP) rather than append-and-commit; reach
for B (Kafka Connect) if the goal shifts from "demonstrate" to "operate cheaply".

Update 2026-12-29: [ADR-006](006-flink-for-stateful-scenarios-only.md) uses Flink for
four hourly-window scenarios (S6 to S9). The landing job stays as decided here.

Special case — Phase 4 throughput: if the single-threaded Python landing job hits a
GIL/throughput ceiling, **that wall is itself a finding** (measure and report it);
a Flink comparison goes to backlog, not a rewrite of this decision.
