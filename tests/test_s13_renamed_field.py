"""S13: upstream renames the field ``amount`` halfway. Nothing reads the new name.

To both code paths the amount is now missing. Wrong setup: ClickHouse fills in 0, and the
landing job sends every such order to the dead-letter topic (S10) and moves on. No
error is raised. Right setup: the landing job stops when one batch holds more unreadable
records than a limit, and ClickHouse keeps rows without an amount out of the orders table.
"""
from __future__ import annotations

import dataclasses
import json

import pytest

from streaming_lab.events import admin, generator, ground_truth
from streaming_lab.events.schema import OrderEvent
from streaming_lab.lake.landing_job import LandingJob, TooManyDeadLetters, read_resume_state
from streaming_lab.query.seam import seam_query
from streaming_lab.realtime import clickhouse as ch
from streaming_lab.reconcile.job import reconcile

from chaos_helpers import lake_totals, produce_to_partitions, read_dead_letters

N = 1_000
RENAMED_FROM = 500
BATCH = 200  # the third batch holds 100 good orders, then 100 renamed ones
COMMITTED = 400  # rows in the two batches before it
START = 1_700_000_000_000


@pytest.fixture
def cfg(env):
    """One partition, batches close by count only. The ClickHouse pipeline reads the same topic."""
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
    ch.drop_pipeline(env.ch_client, cfg)
    admin.delete_topic(cfg)
    admin.delete_topic(dead)


def _no_limit(cfg):
    """The landing job as S10 left it: any number of dead letters is accepted."""
    return dataclasses.replace(cfg, max_dead_letters_per_batch=N)


def _renamed(e: OrderEvent) -> bytes:
    wire = e.to_wire()
    wire["total_amount"] = wire.pop("amount")
    return json.dumps(wire).encode()


def _produce(cfg):
    """Produce N orders, renamed from RENAMED_FROM on. Returns (truth of all, truth of the good half)."""
    events = generator.build_events(N, seed=3, cfg=cfg)
    produce_to_partitions(
        cfg,
        [(0, e.to_json().encode() if i < RENAMED_FROM else _renamed(e)) for i, e in enumerate(events)],
    )
    truths = []
    for part in (events[:RENAMED_FROM], events):
        generator.write_ground_truth(part, cfg.ground_truth_path)
        truths.append(ground_truth.compute(cfg.ground_truth_path, 2**62))
    return truths[1], truths[0]


def _run(cfg) -> int:
    return LandingJob(cfg).run(idle_exit_ms=3000)


def _repair_parser(monkeypatch) -> None:
    """The fix a developer would ship: the parser also accepts the new field name."""
    parse = OrderEvent.from_wire
    monkeypatch.setattr(OrderEvent, "from_wire", lambda d: parse({"amount": d.get("total_amount"), **d}))


def _wait_for_clickhouse(env, cfg, orders: int, rejected: int) -> None:
    rejects = dataclasses.replace(cfg, ch_orders_table=f"{cfg.ch_orders_table}_rejected")
    assert ch.wait_for_count(env.ch_client, orders, cfg) == orders
    assert ch.wait_for_count(env.ch_client, rejected, rejects) == rejected


def _alerts(env, cfg) -> set[str]:
    result = reconcile(
        env.catalog, env.ch_client, cfg, window_start_ms=START, window_end_ms=START + 5_000_000
    )
    print("\nRECON", result.metrics)
    return {a.metric for a in result.alerts}


def test_wrong_renamed_amount_counts_as_zero_and_repair_does_not_help(env, cfg, monkeypatch):
    ch.create_pipeline(env.ch_client, cfg, missing_amount_as_zero=True)
    truth, good_half = _produce(cfg)
    _run(_no_limit(cfg))
    _wait_for_clickhouse(env, cfg, orders=N, rejected=0)

    seam = seam_query(env.catalog, env.ch_client, cfg)
    print("\nWRONG", seam, "truth", truth.gmv)
    assert seam.count == truth.count == N  # the row count looks right
    assert seam.gmv == good_half.gmv != truth.gmv  # the money does not
    assert len(read_dead_letters(cfg)) == N - RENAMED_FROM
    alerts = _alerts(env, cfg)
    assert "count" in alerts and "gmv" not in alerts  # both paths miss the same money

    _repair_parser(monkeypatch)
    assert read_resume_state(cfg).offsets == {0: N}
    assert _run(cfg) == 0  # the stored offset is past the 500
    assert lake_totals(env.catalog, cfg) == (RENAMED_FROM, good_half.event_ids_below_t, good_half.gmv)


def test_right_landing_job_stops_and_a_restart_after_the_repair_lands_all(env, cfg, monkeypatch):
    truth, _ = _produce(cfg)
    for _ in range(2):  # a restart without a repair stops at the same place
        with pytest.raises(TooManyDeadLetters, match=r"^11 unreadable records .* limit 10; .*KeyError: 'amount'"):
            _run(cfg)
        assert lake_totals(env.catalog, cfg)[0] == COMMITTED
        assert read_resume_state(cfg).offsets == {0: COMMITTED}
        assert read_dead_letters(cfg) == []

    _repair_parser(monkeypatch)
    _run(cfg)
    assert lake_totals(env.catalog, cfg) == (N, truth.event_ids_below_t, truth.gmv)
    assert truth.count == N
    assert read_dead_letters(cfg) == []


def test_right_clickhouse_keeps_rows_without_amount_out_of_the_orders(env, cfg):
    ch.create_pipeline(env.ch_client, cfg)
    _, good_half = _produce(cfg)
    _wait_for_clickhouse(env, cfg, orders=RENAMED_FROM, rejected=N - RENAMED_FROM)
    assert ch.seam_side(env.ch_client, 0, cfg) == (good_half.count, good_half.gmv)


def test_limit_reconciliation_is_silent_when_both_paths_reject_the_same_rows(env, cfg):
    ch.create_pipeline(env.ch_client, cfg)
    _produce(cfg)
    _run(_no_limit(cfg))
    _wait_for_clickhouse(env, cfg, orders=RENAMED_FROM, rejected=N - RENAMED_FROM)
    assert lake_totals(env.catalog, cfg)[0] == RENAMED_FROM
    assert _alerts(env, cfg) == set()


def test_limit_seam_stays_short_after_the_repair_until_the_watermark_passes(env, cfg, monkeypatch):
    ch.create_pipeline(env.ch_client, cfg)
    truth, _ = _produce(cfg)
    _wait_for_clickhouse(env, cfg, orders=RENAMED_FROM, rejected=N - RENAMED_FROM)
    _repair_parser(monkeypatch)
    _run(cfg)
    seam = seam_query(env.catalog, env.ch_client, cfg)
    print("\nSEAM AFTER REPAIR", seam, "truth", truth.gmv)
    assert seam.count < truth.count  # ClickHouse does not read its rejected rows again

    # One later order moves T past all of them; from then on they are read from the lake.
    later = OrderEvent("later", "later", "order_created", truth.gmv, 1, START + 60_000)
    produce_to_partitions(cfg, [(0, later.to_json().encode())])
    _run(cfg)
    _wait_for_clickhouse(env, cfg, orders=RENAMED_FROM + 1, rejected=N - RENAMED_FROM)
    seam = seam_query(env.catalog, env.ch_client, cfg)
    assert (seam.count, seam.gmv) == (truth.count + 1, truth.gmv + later.amount)
