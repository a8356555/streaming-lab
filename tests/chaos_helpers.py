"""Shared helpers for the Phase 2 chaos tests."""
from __future__ import annotations

import subprocess
import sys
from decimal import Decimal

from confluent_kafka import Consumer, Producer, TopicPartition

from streaming_lab.config import Config


def produce_to_partitions(cfg: Config, records: list[tuple[int, bytes]]) -> None:
    """Produce raw values to chosen partitions, in list order."""
    producer = Producer({"bootstrap.servers": cfg.kafka_bootstrap, "enable.idempotence": True})
    for partition, value in records:
        producer.produce(cfg.topic, value=value, partition=partition)
        producer.poll(0)
    assert producer.flush(30) == 0


def run_with_fault(module: str, env: dict, *, fault_crash_after: int) -> int:
    """Run a landing module that SIGKILLs itself after `fault_crash_after` reads.

    Returns the process return code (negative signal number on the self-kill).
    Deterministic crash at a precise mechanism point -- see landing_job._maybe_crash.
    """
    p = subprocess.Popen(
        [sys.executable, "-m", module, "--idle-exit-ms", "600000",
         "--fault-crash-after", str(fault_crash_after)],
        env=env,
    )
    return p.wait()


def run_clean(module: str, env: dict, *, final_idle_ms: int = 5000) -> None:
    """Run a landing module to completion (clean idle exit)."""
    p = subprocess.Popen(
        [sys.executable, "-m", module, "--idle-exit-ms", str(final_idle_ms)], env=env
    )
    assert p.wait() == 0


def lake_totals(catalog, cfg: Config) -> tuple[int, frozenset[str], Decimal]:
    """(rows, event ids, GMV) read straight from the lake table, without dedup."""
    rows = catalog.load_table(cfg.orders_identifier).scan().to_arrow().to_pylist()
    gmv = sum((r["amount"] if r["event_type"] == "order_created" else -r["amount"] for r in rows), Decimal(0))
    return len(rows), frozenset(r["event_id"] for r in rows), gmv


def read_dead_letters(cfg: Config) -> list[dict]:
    """Every record in the dead-letter topic: its headers plus the original value."""
    consumer = Consumer({"bootstrap.servers": cfg.kafka_bootstrap, "group.id": f"check_{cfg.dead_letter_topic}"})
    tp = TopicPartition(cfg.dead_letter_topic, 0, 0)
    _, end = consumer.get_watermark_offsets(tp, timeout=10)
    consumer.assign([tp])
    out = []
    while len(out) < end:
        msg = consumer.poll(10)
        assert msg is not None and not msg.error(), f"read {len(out)} of {end} dead letters"
        out.append({**{k: v.decode() for k, v in msg.headers()}, "value": msg.value()})
    consumer.close()
    return out
