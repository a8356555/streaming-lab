"""Landing job: Redpanda -> Parquet -> Iceberg, with offsets in the snapshot.

This is the heart of the repo. It proves exactly-once = "progress and data in
one transaction":

  * Kafka offsets are managed MANUALLY (enable.auto.commit=False, we assign+seek
    ourselves). We never trust the consumer-group offset. On start we read the
    resume offsets from the latest Iceberg snapshot summary and seek to them.
  * Each micro-batch: write a Parquet data file and, in the SAME Iceberg commit,
    stamp the snapshot summary with the next offsets + watermark T + per-partition
    max event_time + a commit sequence number.
  * The Iceberg commit (SqlCatalog pointer swap) is atomic. Crash before it ->
    the just-written Parquet is an unreferenced orphan (invisible, no double
    count). Crash after it -> offsets are already durable, restart resumes past
    them (no loss, no reprocessing).

Run as a process (``python -m streaming_lab.lake.landing_job``) so the crash test
can SIGKILL a real pid.
"""
from __future__ import annotations

import json
import os
import signal
import time
from dataclasses import dataclass, field
from decimal import InvalidOperation

import pyarrow as pa
from confluent_kafka import OFFSET_BEGINNING, Consumer, Message, Producer, TopicPartition

from streaming_lab.config import CONFIG, Config
from streaming_lab.events.schema import OrderEvent
from streaming_lab.lake.catalog import get_catalog, load_table_with_retry
from streaming_lab.lake.watermark import compute_watermark

# Snapshot summary keys (contract, see phase-1-plan §2.1)
K_OFFSETS = "streaming-lab.kafka.offsets"
K_WATERMARK = "streaming-lab.watermark.event_time_ms"
K_LATENESS = "streaming-lab.watermark.lateness_window_ms"
K_PART_MAX = "streaming-lab.watermark.per_partition_max_ms"
K_BATCH_N = "streaming-lab.batch.event_count"
K_SEQ = "streaming-lab.commit.seq"
K_OBS_LATENESS = "streaming-lab.watermark.observed_max_lateness_ms"


# What OrderEvent.from_json raises on a malformed record: bad UTF-8, bad JSON, an
# unknown event_type or a bad integer (ValueError), a missing field (KeyError), a
# value of the wrong JSON type or no value at all (TypeError), a bad amount (InvalidOperation).
PARSE_ERRORS = (ValueError, KeyError, TypeError, InvalidOperation)


class TooManyDeadLetters(RuntimeError):
    """One batch holds more unreadable records than the limit: suspect the format, not a record."""


def _maybe_crash(fault_crash_after: int, reads: int) -> None:
    """Real SIGKILL on self at a deterministic mechanism point (for chaos tests).

    Wall-clock sleep-then-kill cannot reliably hit the narrow "offset committed,
    data not yet written" window because subprocess startup dominates. Firing
    SIGKILL exactly at ``reads == fault_crash_after`` makes the crash deterministic
    while remaining a genuine kill -9.
    """
    if fault_crash_after and reads >= fault_crash_after:
        os.kill(os.getpid(), signal.SIGKILL)


def _summary_props(snapshot) -> dict[str, str]:
    """Extract custom properties from a snapshot summary across pyiceberg versions."""
    if snapshot is None:
        return {}
    summary = snapshot.summary
    props = getattr(summary, "additional_properties", None)
    if props is not None:
        return dict(props)
    try:
        return dict(summary)
    except Exception:  # pragma: no cover - defensive
        return {}


@dataclass
class ResumeState:
    offsets: dict[int, int] = field(default_factory=dict)  # partition -> next offset to consume
    per_partition_max_ms: dict[int, int] = field(default_factory=dict)
    watermark_t_ms: int = 0
    commit_seq: int = 0
    observed_max_lateness_ms: int = 0


def read_resume_state(cfg: Config = CONFIG) -> ResumeState:
    tbl = load_table_with_retry(cfg.orders_identifier, cfg)
    props = _summary_props(tbl.current_snapshot())
    st = ResumeState()
    if K_OFFSETS in props:
        st.offsets = {int(k): int(v) for k, v in json.loads(props[K_OFFSETS]).items()}
    if K_PART_MAX in props:
        st.per_partition_max_ms = {int(k): int(v) for k, v in json.loads(props[K_PART_MAX]).items()}
    st.watermark_t_ms = int(props.get(K_WATERMARK, "0"))
    st.commit_seq = int(props.get(K_SEQ, "0"))
    st.observed_max_lateness_ms = int(props.get(K_OBS_LATENESS, "0"))
    return st


@dataclass
class Record:
    partition: int
    offset: int
    event: OrderEvent


def _arrow_batch(arrow_schema: pa.Schema, events: list[OrderEvent]) -> pa.Table:
    event_time = pa.array(
        [e.event_time_ms for e in events], type=pa.timestamp("ms", tz="UTC")
    ).cast(pa.timestamp("us", tz="UTC"))
    columns = {
        "event_id": pa.array([e.event_id for e in events], type=pa.string()),
        "order_id": pa.array([e.order_id for e in events], type=pa.string()),
        "event_type": pa.array([e.event_type for e in events], type=pa.string()),
        "amount": pa.array([e.amount for e in events], type=pa.decimal128(18, 2)),
        "user_id": pa.array([e.user_id for e in events], type=pa.int64()),
        "event_time": event_time,
    }
    return pa.table({f.name: columns[f.name] for f in arrow_schema}, schema=arrow_schema)


class LandingJob:
    def __init__(self, cfg: Config = CONFIG):
        self.cfg = cfg
        self.tbl = load_table_with_retry(cfg.orders_identifier, cfg)
        self.catalog = self.tbl.catalog
        self.arrow_schema = self.tbl.schema().as_arrow()
        self.state = read_resume_state(cfg)
        self.consumer = Consumer(
            {
                "bootstrap.servers": cfg.kafka_bootstrap,
                "group.id": "landing_job",  # present, but offsets come from the snapshot
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        self._assign_from_state()
        self._dead_letters = (
            Producer({"bootstrap.servers": cfg.kafka_bootstrap, "enable.idempotence": True})
            if cfg.dead_letter_topic
            else None
        )
        self._dead_letter_errors: list[str] = []

    def _assign_from_state(self) -> None:
        partitions = [
            TopicPartition(self.cfg.topic, p, self.state.offsets.get(p, OFFSET_BEGINNING))
            for p in range(self.cfg.num_partitions)
        ]
        self.consumer.assign(partitions)

    def _send_dead_letter(self, msg, error: Exception) -> None:
        """Queue the original bytes for the dead-letter topic; origin and reason go in headers."""
        self._dead_letters.produce(
            self.cfg.dead_letter_topic,
            key=msg.key(),
            value=msg.value(),
            headers={
                "source_topic": msg.topic(),
                "source_partition": str(msg.partition()),
                "source_offset": str(msg.offset()),
                "reason": f"{type(error).__name__}: {error}",
            },
            on_delivery=lambda err, _: err and self._dead_letter_errors.append(str(err)),
        )

    def _flush_dead_letters(self) -> None:
        """Raise unless every queued dead letter is stored: the commit skips those records."""
        unsent = self._dead_letters.flush(30)
        if unsent or self._dead_letter_errors:
            raise RuntimeError(
                f"dead letters not stored: {unsent} unsent, errors {self._dead_letter_errors}"
            )

    def _commit_batch(self, batch: list[Record], unreadable: list[tuple[Message, Exception]]) -> None:
        """Write Parquet + stamp offsets/watermark into ONE Iceberg snapshot.

        ``unreadable`` holds the records that could not be parsed since the previous
        commit. They go to the dead-letter topic first. The stored offset moves past
        them too, also when one is the last record of the batch or ``batch`` is empty.
        Their event time is unknown, so they do not move the watermark.
        """
        if unreadable:
            for msg, error in unreadable:
                self._send_dead_letter(msg, error)
            self._flush_dead_letters()
        events = [r.event for r in batch]

        # next offset to consume per partition = max seen offset in batch + 1
        next_offsets = dict(self.state.offsets)
        for r in batch:
            next_offsets[r.partition] = max(next_offsets.get(r.partition, -1), r.offset + 1)
        for msg, _ in unreadable:
            next_offsets[msg.partition()] = max(next_offsets.get(msg.partition(), -1), msg.offset() + 1)

        # per-partition max event_time (monotonic merge with prior state)
        part_max = dict(self.state.per_partition_max_ms)
        for r in batch:
            part_max[r.partition] = max(part_max.get(r.partition, 0), r.event.event_time_ms)

        t_new = compute_watermark(
            part_max,
            self.cfg.lateness_window_ms,
            previous_t_ms=self.state.watermark_t_ms,
            expected_partitions=self.cfg.num_partitions,
            global_max=self.cfg.watermark_global_max,
        )
        seq = self.state.commit_seq + 1

        # Diagnostic: how far behind the running max did any event arrive? If this
        # exceeds the configured window W, the seam can drop late events -> the
        # signal that W (the conservative static lateness window) is too small.
        global_max = max(part_max.values(), default=0)
        obs_lateness = max(
            self.state.observed_max_lateness_ms,
            max((global_max - e.event_time_ms for e in events), default=0),
        )

        snapshot_properties = {
            K_OFFSETS: json.dumps({str(k): v for k, v in next_offsets.items()}),
            K_WATERMARK: str(t_new),
            K_LATENESS: str(self.cfg.lateness_window_ms),
            K_PART_MAX: json.dumps({str(k): v for k, v in part_max.items()}),
            K_BATCH_N: str(len(events)),
            K_SEQ: str(seq),
            K_OBS_LATENESS: str(obs_lateness),
        }

        arrow_tbl = _arrow_batch(self.arrow_schema, events)
        # append() writes the data file then atomically swaps the catalog pointer
        # to the new snapshot carrying snapshot_properties. Offsets + data commit together.
        self.tbl.append(arrow_tbl, snapshot_properties=snapshot_properties)

        # only advance in-memory state AFTER the commit returns
        self.state.offsets = next_offsets
        self.state.per_partition_max_ms = part_max
        self.state.watermark_t_ms = t_new
        self.state.commit_seq = seq
        self.state.observed_max_lateness_ms = obs_lateness

    def run(self, idle_exit_ms: int = 0, max_batches: int = 0, fault_crash_after: int = 0) -> int:
        """Consume and commit micro-batches. Returns number of batches committed.

        ``idle_exit_ms`` > 0: exit cleanly after this long with no new messages
        (used by tests to run the job to completion). ``max_batches`` > 0: stop
        after that many commits.
        """
        batch: list[Record] = []
        unreadable: list[tuple[Message, Exception]] = []  # sent to the dead-letter topic at commit
        pending = 0  # records read since the last commit, unreadable ones included
        last_flush = time.time()
        last_msg = time.time()
        committed = 0
        reads = 0
        try:
            while True:
                msg = self.consumer.poll(0.2)
                now = time.time()
                if msg is None:
                    if pending and (now - last_flush) >= self.cfg.batch_max_seconds:
                        self._commit_batch(batch, unreadable)
                        committed += 1
                        batch, unreadable, pending = [], [], 0
                        last_flush = now
                        if max_batches and committed >= max_batches:
                            break
                    if idle_exit_ms and (now - last_msg) * 1000 >= idle_exit_ms:
                        if pending:
                            self._commit_batch(batch, unreadable)
                            committed += 1
                        break
                    continue
                if msg.error():
                    continue
                last_msg = now
                try:
                    event = OrderEvent.from_json(msg.value())
                except PARSE_ERRORS as e:
                    if self._dead_letters is None:
                        raise
                    unreadable.append((msg, e))
                    if len(unreadable) > self.cfg.max_dead_letters_per_batch:
                        raise TooManyDeadLetters(
                            f"{len(unreadable)} unreadable records in one batch, limit "
                            f"{self.cfg.max_dead_letters_per_batch}; nothing of this batch is "
                            f"committed. Last one: {type(e).__name__}: {e} "
                            f"(partition {msg.partition()}, offset {msg.offset()})"
                        ) from e
                else:
                    batch.append(Record(msg.partition(), msg.offset(), event))
                pending += 1
                reads += 1
                # Deterministic fault injection: real SIGKILL at a precise mechanism
                # point (records read, before any commit). The correct path has NOT
                # advanced any offset here, so recovery loses nothing.
                _maybe_crash(fault_crash_after, reads)
                if pending >= self.cfg.batch_max_events or (now - last_flush) >= self.cfg.batch_max_seconds:
                    self._commit_batch(batch, unreadable)
                    committed += 1
                    batch, unreadable, pending = [], [], 0
                    last_flush = now
                    if max_batches and committed >= max_batches:
                        break
        finally:
            self.consumer.close()
        return committed


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--idle-exit-ms", type=int, default=0)
    ap.add_argument("--max-batches", type=int, default=0)
    ap.add_argument("--fault-crash-after", type=int, default=0)
    args = ap.parse_args()
    job = LandingJob()
    n = job.run(
        idle_exit_ms=args.idle_exit_ms,
        max_batches=args.max_batches,
        fault_crash_after=args.fault_crash_after,
    )
    print(f"committed_batches={n} watermark_t_ms={job.state.watermark_t_ms} commit_seq={job.state.commit_seq}")
