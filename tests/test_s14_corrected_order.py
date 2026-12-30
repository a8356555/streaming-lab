"""S14: upstream corrects the amount of an old order.

100 orders of 10.00 are landed, then order 5 is corrected to 4.00. Storage is append-only
(ADR-003): no row is updated. What the correction does to GMV depends on how it is sent.
"""
from __future__ import annotations

import dataclasses
from decimal import Decimal

from streaming_lab.events import generator, ground_truth
from streaming_lab.events.schema import ORDER_CANCELLED, ORDER_CREATED, OrderEvent
from streaming_lab.lake.landing_job import LandingJob
from streaming_lab.query.seam import seam_query
from streaming_lab.realtime import clickhouse as ch

from chaos_helpers import produce_to_partitions

N = 100
START = 1_700_000_000_000
ORDERS = [
    OrderEvent(f"e{i}", f"o{i}", ORDER_CREATED, Decimal("10.00"), 1, START + i * 1000) for i in range(N)
]
OLD = ORDERS[5]
SAME_ID = dataclasses.replace(OLD, amount=Decimal("4.00"))
NEW_ID = dataclasses.replace(SAME_ID, event_id="e5-corrected")
CANCEL = dataclasses.replace(OLD, event_id="e5-cancelled", event_type=ORDER_CANCELLED)


def _land(env, events, total: int) -> None:
    cfg = env.cfg
    produce_to_partitions(cfg, [(i % cfg.num_partitions, e.to_json().encode()) for i, e in enumerate(events)])
    LandingJob(cfg).run(idle_exit_ms=3000)
    assert ch.wait_for_count(env.ch_client, total, cfg) == total


def _correct(env, correction) -> tuple[Decimal, Decimal]:
    """Land the orders, then the correction. Returns (seam GMV, ground truth)."""
    _land(env, ORDERS, N)
    _land(env, correction, N + len(correction))
    generator.write_ground_truth([SAME_ID if e is OLD else e for e in ORDERS], env.cfg.ground_truth_path)
    return (
        seam_query(env.catalog, env.ch_client, env.cfg).gmv,
        ground_truth.compute(env.cfg.ground_truth_path, 0).gmv,
    )


def test_wrong_resend_with_a_new_event_id_counts_both_versions(env):
    gmv, truth = _correct(env, [NEW_ID])
    assert truth == Decimal("994.00")
    assert gmv == Decimal("1004.00")


def test_wrong_resend_with_the_same_event_id_stores_two_amounts_under_one_id(env):
    gmv, truth = _correct(env, [SAME_ID])
    print("\nSAME ID", gmv, "truth", truth)  # differs between runs
    both = [Decimal("4.00"), Decimal("10.00")]
    lake = env.catalog.load_table(env.cfg.orders_identifier).scan().to_arrow().to_pylist()
    assert sorted(r["amount"] for r in lake if r["event_id"] == OLD.event_id) == both
    rows = env.ch_client.query(
        f"SELECT amount FROM {env.cfg.ch_orders_table} WHERE event_id = '{OLD.event_id}' ORDER BY amount"
    ).result_rows
    assert [r[0] for r in rows] == both
    # The dedup keeps any one of the two. Which one is not defined, so both answers are accepted.
    assert gmv in (truth, Decimal("1000.00"))


def test_right_cancel_the_old_amount_and_create_the_new_one(env):
    gmv, truth = _correct(env, [CANCEL, NEW_ID])
    assert gmv == truth == Decimal("994.00")
