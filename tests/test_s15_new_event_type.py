"""S15: upstream adds the event type ``order_paid``. The amount is the order's amount again.

Wrong setup: ClickHouse stores the new rows, and the GMV query reads "not created" as
"cancelled", so every paid order drops to 0. This was the behaviour of this repo until
S15. Right setup: only the known types enter the orders table; the others are kept
apart and counted. The landing job already sent unknown types to the dead-letter topic.
"""
from __future__ import annotations

import dataclasses
import json
from decimal import Decimal

import pytest

from streaming_lab.events import admin, generator, ground_truth
from streaming_lab.events.schema import OrderEvent
from streaming_lab.lake.landing_job import LandingJob, TooManyDeadLetters
from streaming_lab.query.seam import seam_query
from streaming_lab.realtime import clickhouse as ch
from streaming_lab.reconcile.job import reconcile

from chaos_helpers import produce_to_partitions, read_dead_letters

START = 1_700_000_000_000
ORDERS = [
    OrderEvent(f"e{i}", f"o{i}", "order_created", Decimal("10.00"), 1, START + i * 1000) for i in range(100)
]
PAID = 5  # below the limit of 10 dead letters per batch, so the landing job goes on


@pytest.fixture
def cfg(env):
    """One partition, a dead-letter topic, and a pipeline that reads the same topic."""
    cfg = dataclasses.replace(
        env.cfg,
        topic=f"{env.cfg.topic}_p1",
        num_partitions=1,
        batch_max_seconds=999.0,  # one batch, so all new records count toward one limit
        dead_letter_topic=f"{env.cfg.topic}_dead",
    )
    dead = dataclasses.replace(cfg, topic=cfg.dead_letter_topic)
    admin.create_topic(cfg)
    admin.create_topic(dead)
    yield cfg
    ch.drop_pipeline(env.ch_client, cfg)
    admin.delete_topic(cfg)
    admin.delete_topic(dead)


def _paid(e: OrderEvent) -> bytes:
    return json.dumps({**e.to_wire(), "event_id": f"paid-{e.event_id}", "event_type": "order_paid"}).encode()


def _produce(cfg, paid: int) -> Decimal:
    """Produce the orders, then a payment for the last ``paid`` of them. Returns the true GMV."""
    values = [e.to_json().encode() for e in ORDERS] + [_paid(e) for e in ORDERS[len(ORDERS) - paid :]]
    produce_to_partitions(cfg, [(0, v) for v in values])
    generator.write_ground_truth(ORDERS, cfg.ground_truth_path)
    return ground_truth.compute(cfg.ground_truth_path, 2**62).gmv


def _alerts(env, cfg) -> set[str]:
    result = reconcile(env.catalog, env.ch_client, cfg, window_start_ms=START, window_end_ms=START + 200_000)
    print("\nRECON", result.metrics)
    return {a.metric for a in result.alerts}


def test_wrong_a_payment_is_subtracted_like_a_cancellation(env, cfg):
    ch.create_pipeline(env.ch_client, cfg, any_event_type=True)
    truth = _produce(cfg, PAID)
    LandingJob(cfg).run(idle_exit_ms=3000)
    assert ch.wait_for_count(env.ch_client, len(ORDERS) + PAID, cfg) == len(ORDERS) + PAID

    assert truth == Decimal("1000.00")
    assert ch.seam_side(env.ch_client, 0, cfg) == (len(ORDERS) + PAID, Decimal("950.00"))
    # Below the watermark the lake answers, and it has no payments. Only the last two of the
    # five are still read from ClickHouse, so the error shrinks as the watermark moves on.
    seam = seam_query(env.catalog, env.ch_client, cfg)
    print("\nWRONG", seam, "truth", truth)
    assert (seam.count, seam.gmv) == (len(ORDERS) + 2, Decimal("980.00"))
    assert _alerts(env, cfg) == {"count", "gmv"}  # only ClickHouse has the payments


def test_right_unknown_types_stay_out_of_the_orders_and_are_counted(env, cfg):
    ch.create_pipeline(env.ch_client, cfg)
    truth = _produce(cfg, PAID)
    LandingJob(cfg).run(idle_exit_ms=3000)
    rejects = dataclasses.replace(cfg, ch_orders_table=f"{cfg.ch_orders_table}_rejected")
    assert ch.wait_for_count(env.ch_client, PAID, rejects) == PAID
    assert ch.wait_for_count(env.ch_client, len(ORDERS), cfg) == len(ORDERS)

    seam = seam_query(env.catalog, env.ch_client, cfg)
    assert (seam.count, seam.gmv) == (len(ORDERS), truth)
    assert len(read_dead_letters(cfg)) == PAID
    assert _alerts(env, cfg) == set()


def test_limit_the_landing_job_stops_when_the_new_type_is_common(env, cfg):
    _produce(cfg, 11)
    with pytest.raises(TooManyDeadLetters, match="unknown event_type: order_paid"):
        LandingJob(cfg).run(idle_exit_ms=3000)
