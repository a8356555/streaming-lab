"""Shared helpers for the Phase 2 chaos tests."""
from __future__ import annotations

import subprocess
import sys

from confluent_kafka import Producer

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
