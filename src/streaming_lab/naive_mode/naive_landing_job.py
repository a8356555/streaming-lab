"""Naive landing path -- the antagonist that offset-in-snapshot exists to beat.

This is the dual-write mistake made concrete: the consumer's progress (Kafka
offsets) lives in the CONSUMER GROUP and is committed on a timer for everything read
so far, written or not, in a DIFFERENT transaction from the data write (a periodic
Parquet append to the naive Iceberg table). Nothing makes the two atomic.

The failure timing: kill -9 lands after offsets for a batch were committed but
before that batch was appended. On restart the consumer resumes from the committed
group offset, past those records -> they are PERMANENTLY lost from the naive lake.
The cause is the order (progress first, data second), not Kafka storing the offset:
a crash after an append but before the next progress commit replays and DUPLICATES
rows instead. The crash test exercises only the loss case.
The correct LandingJob cannot lose them: its offsets only advance inside the same
snapshot as the data.

Runnable as a process so the crash test can SIGKILL a real pid.
"""
from __future__ import annotations

import os
import signal
import time

from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

from streaming_lab.config import CONFIG, Config
from streaming_lab.events.schema import OrderEvent
from streaming_lab.lake.catalog import load_table_with_retry
from streaming_lab.lake.landing_job import _arrow_batch


class NaiveLandingJob:
    def __init__(self, cfg: Config = CONFIG):
        self.cfg = cfg
        self.tbl = load_table_with_retry(cfg.naive_orders_identifier, cfg)
        self.catalog = self.tbl.catalog
        self.arrow_schema = self.tbl.schema().as_arrow()
        self.consumer = Consumer(
            {
                "bootstrap.servers": cfg.kafka_bootstrap,
                "group.id": f"naive_landing_{cfg.topic}",  # progress lives HERE, not in the snapshot
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        # Explicit assign + resume from the CONSUMER-GROUP committed offset. Using
        # assign (not subscribe) avoids rebalance latency so the failure is
        # deterministic; the naiveness is that progress is committed separately from
        # (and possibly before) the data write -- not in subscribe vs assign.
        tps = [TopicPartition(cfg.topic, p) for p in range(cfg.num_partitions)]
        committed = self.consumer.committed(tps, timeout=10)
        for tp in committed:
            if tp.offset < 0:  # no prior commit for this partition
                tp.offset = OFFSET_BEGINNING
        self.consumer.assign(committed)

    COMMIT_INTERVAL_S = 0.5  # progress cadence, decoupled from the data append

    def _append(self, events: list[OrderEvent]) -> None:
        self.tbl.append(_arrow_batch(self.arrow_schema, events))

    def _commit_progress(self, read_offsets: dict[int, int]) -> None:
        tps = [TopicPartition(self.cfg.topic, p, off + 1) for p, off in read_offsets.items()]
        if tps:
            self.consumer.commit(offsets=tps, asynchronous=False)

    def run(self, idle_exit_ms: int = 0, max_batches: int = 0, fault_crash_after: int = 0) -> int:
        batch: list[OrderEvent] = []
        read_offsets: dict[int, int] = {}
        last_flush = time.time()
        last_commit = time.time()
        last_msg = time.time()
        committed = 0
        reads = 0
        try:
            while True:
                msg = self.consumer.poll(0.2)
                now = time.time()
                if msg is None:
                    if batch and (now - last_flush) >= self.cfg.batch_max_seconds:
                        self._append(batch)
                        batch = []
                        committed += 1
                        last_flush = now
                        if max_batches and committed >= max_batches:
                            break
                    if read_offsets and (now - last_commit) >= self.COMMIT_INTERVAL_S:
                        self._commit_progress(read_offsets)
                        last_commit = now
                    if idle_exit_ms and (now - last_msg) * 1000 >= idle_exit_ms:
                        if batch:
                            self._append(batch)
                            committed += 1
                        self._commit_progress(read_offsets)
                        break
                    continue
                if msg.error():
                    continue
                last_msg = now
                read_offsets[msg.partition()] = msg.offset()
                batch.append(OrderEvent.from_json(msg.value().decode()))
                reads += 1
                # NAIVE BUG made deterministic: at the fault point, commit progress
                # (the naive bookkeeping) and THEN crash before the batch is appended.
                # On restart, recovery resumes past the committed offset -> the
                # un-appended batch is lost forever.
                if fault_crash_after and reads >= fault_crash_after:
                    self._commit_progress(read_offsets)
                    os.kill(os.getpid(), signal.SIGKILL)
                # NAIVE BUG: progress is committed on its OWN cadence, in a different
                # transaction from the batched data append below.
                if (now - last_commit) >= self.COMMIT_INTERVAL_S:
                    self._commit_progress(read_offsets)
                    last_commit = now
                if len(batch) >= self.cfg.batch_max_events or (now - last_flush) >= self.cfg.batch_max_seconds:
                    self._append(batch)
                    batch = []
                    committed += 1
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
    job = NaiveLandingJob()
    n = job.run(
        idle_exit_ms=args.idle_exit_ms,
        max_batches=args.max_batches,
        fault_crash_after=args.fault_crash_after,
    )
    print(f"naive committed_batches={n}")
