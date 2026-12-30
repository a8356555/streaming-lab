# ADR-006: Flink for the stateful scenarios only; the landing job stays Python

> Status: **ACCEPTED** (owner approved the scope, the apache-flink dependency, one extra
> image and one extra CI job on 2026-12-29)

## Context

ADR-004 chose a plain Python consumer for the landing job and named a trigger for
Flink: a workload that needs stateful streaming. "Stateful" means the job must
remember something between records, for example the orders of an hour that is not
finished yet.

Scenarios S6 to S9 (`docs/FINDINGS.md`) need exactly that: one-hour windows by event
time, late orders, state that must survive a restart. The repo also holds three
PyFlink jobs from 2023 (`_materials/flink-reference/`) that contain two of the
patterns under test: `CheckpointingMode.EXACTLY_ONCE` set on every job, and
`self.last_window_count`, a Python attribute used as state
(`realtime_metrics_job.py`, lines 34 and 48 to 51).

## Options

| Option | For | Against |
|---|---|---|
| **A. One PyFlink job for S6 to S9, landing job unchanged (chosen)** | the scenarios run on the engine where these mistakes are made; the 2023 code can be quoted line by line; the commit under test in ADR-001 stays one visible Python call | a second image (1.66 GB), a JVM, a second test harness |
| B. Hand-written windows in Python | no new dependency | would test my own window code, not Flink's behaviour; says nothing about savepoints or Flink state |
| C. Move the landing job to Flink as well | one engine | the offset-and-data commit of ADR-001 would sit inside a connector and could no longer be killed at a chosen point (ADR-004) |

## Decision

**Option A.**

- **What the code does.** `src/streaming_lab/flink/hourly_revenue_job.py` is one job
  with one switch per scenario (late side output, allowed lateness, where the day
  total is kept; since S11 and S12 also dedup inside the window, and window length
  and offset). `tests_flink/conftest.py` starts it in a local
  mini-cluster (one JVM inside the test container, parallelism 1) and reads the
  result from ClickHouse. The landing job, the seam query and their tests are not
  touched.
- **Versions.** apache-flink 1.20.6 with Kafka connector 3.4.0-1.20, Python 3.11,
  OpenJDK 17. The Flink downloads page (read 2026-12-29) lists 1.20.6 as the LTS
  release and connector 3.4.0 for 1.20.x. 2.4.0 is newer, but the page lists
  connector 5.1.0 for 2.2.x and 2.3.x only, so no connector was confirmed for it.
  The PyFlink calls the job needs (side output for late data, allowed lateness,
  `trigger_savepoint`) were checked in the installed 1.20.6 package before use.
- **Evidence.** 13 tests in `tests_flink/`; wrong and right numbers and the limits
  of each test are in `docs/FINDINGS.md`.
- **Cost.** The Flink image is 1.66 GB. The JVM that PyFlink starts grew by about
  30 MB per job start in one measured run (355 MB early in a pytest session, 730 MB
  near the end of 9 tests with 14 job starts), so `make flink-test` runs one pytest process per file. The
  cause was not investigated.

## What this does not cover

A mini-cluster in one JVM is not a Flink cluster. Nothing here tests more than one
partition, parallelism above 1, a killed process, periodic checkpoints or Kafka
transactions. `docs/FINDINGS.md` lists these under "Other Flink pitfalls, not
tested here".

## Reversal trigger

Drop the Flink part if the image or the JVM makes CI unreliable (the CI job passed
on 2026-12-30 for commit cc7af6b, with S6 to S9, S11 and S12). Extend it, with a new ADR, only when a scenario needs a real kill or a
transactional sink; that needs periodic checkpoints and a way to gate on them.
