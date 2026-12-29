"""S10: one record that cannot be parsed stops the landing job for good.

The job raises while it reads the record, before the batch commits. The stored offset
stays in front of the record, so every restart reads it again and raises again. The
right setup sends the record to a dead-letter topic (a topic for records the job could
not process) and moves the stored offset past it.
"""
from __future__ import annotations

import dataclasses
import json
from decimal import Decimal, InvalidOperation

import pytest
from confluent_kafka import Consumer, TopicPartition

from streaming_lab.events import admin, generator, ground_truth
from streaming_lab.events.schema import OrderEvent
from streaming_lab.lake.landing_job import LandingJob, read_resume_state

from chaos_helpers import produce_to_partitions

N = 1_000
BATCH = 100
POISON_OFFSET = 400


@pytest.fixture
def cfg(env):
    """A one-partition orders topic and a dead-letter topic; batches close by count only."""
    cfg = dataclasses.replace(
        env.cfg,
        topic=f"{env.cfg.topic}_p1",
        num_partitions=1,
        batch_max_events=BATCH,
        batch_max_seconds=999.0,
        dead_letter_topic=f"{env.cfg.topic}_dead",
    )
    dead = dataclasses.replace(cfg, topic=cfg.dead_letter_topic)
    admin.create_topic(cfg)
    admin.create_topic(dead)
    yield cfg
    admin.delete_topic(cfg)
    admin.delete_topic(dead)


def _poison(e: OrderEvent) -> bytes:
    return json.dumps({**e.to_wire(), "amount": "N/A"}).encode()


def _produce(cfg, bad_offsets, n: int = N) -> ground_truth.GroundTruth:
    """Produce n records, malformed at bad_offsets. Ground truth covers the good ones."""
    events = generator.build_events(n, seed=10, cfg=cfg)
    good = [e for i, e in enumerate(events) if i not in bad_offsets]
    generator.write_ground_truth(good, cfg.ground_truth_path)
    produce_to_partitions(
        cfg,
        [(0, _poison(e) if i in bad_offsets else e.to_json().encode()) for i, e in enumerate(events)],
    )
    return ground_truth.compute(cfg.ground_truth_path, 2**62)


def _run(cfg) -> int:
    return LandingJob(cfg).run(idle_exit_ms=4000)


def _lake(env, cfg) -> tuple[int, frozenset[str], Decimal]:
    """(rows, event ids, GMV) read straight from the lake table, without dedup."""
    rows = env.catalog.load_table(cfg.orders_identifier).scan().to_arrow().to_pylist()
    gmv = sum((r["amount"] if r["event_type"] == "order_created" else -r["amount"] for r in rows), Decimal(0))
    return len(rows), frozenset(r["event_id"] for r in rows), gmv


def _dead_letters(cfg) -> list[dict]:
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


def test_wrong_poison_message_blocks_every_restart(env, cfg):
    gt = _produce(cfg, {POISON_OFFSET})
    assert gt.count == N - 1
    no_dead_letters = dataclasses.replace(cfg, dead_letter_topic="")
    for _ in range(3):
        with pytest.raises(InvalidOperation):
            _run(no_dead_letters)
        assert _lake(env, cfg)[0] == POISON_OFFSET
        assert read_resume_state(cfg).offsets == {0: POISON_OFFSET}


def test_right_poison_message_goes_to_dead_letter_topic(env, cfg):
    gt = _produce(cfg, {POISON_OFFSET})
    assert _run(cfg) == N // BATCH
    assert _lake(env, cfg) == (N - 1, gt.event_ids_below_t, gt.gmv)
    assert gt.count == N - 1
    assert read_resume_state(cfg).offsets == {0: N}

    [dead] = _dead_letters(cfg)
    assert (dead["source_topic"], dead["source_partition"], dead["source_offset"]) == (
        cfg.topic, "0", str(POISON_OFFSET),
    )
    assert dead["reason"].startswith("InvalidOperation")
    assert json.loads(dead["value"])["amount"] == "N/A"


@pytest.mark.parametrize(
    ("n", "bad"),
    [
        pytest.param(N, range(N - 1, N), id="last-record-of-a-batch"),
        pytest.param(N, range(0, BATCH), id="first-batch-all-bad"),
        pytest.param(N, range(N - BATCH, N), id="last-batch-all-bad"),
        pytest.param(N + 1, range(N, N + 1), id="alone-at-the-end-of-the-topic"),
    ],
)
def test_right_skipped_record_moves_the_stored_offset(env, cfg, n, bad):
    gt = _produce(cfg, bad, n)
    _run(cfg)
    assert read_resume_state(cfg).offsets == {0: n}
    assert _run(cfg) == 0  # a restart reads nothing again
    assert _lake(env, cfg) == (n - len(bad), gt.event_ids_below_t, gt.gmv)
    assert [int(d["source_offset"]) for d in _dead_letters(cfg)] == list(bad)


def test_limit_crash_between_dead_letter_and_commit_repeats_the_dead_letter(env, cfg):
    gt = _produce(cfg, {POISON_OFFSET})
    job = LandingJob(cfg)
    commit = job.tbl.append

    def append_or_fail(rows, snapshot_properties):
        if len(rows) == BATCH - 1:  # the batch that holds the malformed record
            raise ConnectionError("commit failed")
        commit(rows, snapshot_properties=snapshot_properties)

    job.tbl.append = append_or_fail
    with pytest.raises(ConnectionError):
        job.run(idle_exit_ms=4000)
    assert read_resume_state(cfg).offsets == {0: POISON_OFFSET}

    _run(cfg)
    assert _lake(env, cfg) == (N - 1, gt.event_ids_below_t, gt.gmv)  # orders: exact
    assert [d["source_offset"] for d in _dead_letters(cfg)] == [str(POISON_OFFSET)] * 2
