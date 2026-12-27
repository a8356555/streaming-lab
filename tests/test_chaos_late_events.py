"""Chaos scenario 1: late events -- show the seam drop, then fix with a bigger window.

Alan's ratified order (ADR-002): make the failure visible first, then fix it with a
conservative static lateness window (T stays MONOTONIC -- it never rolls back; a
larger W simply keeps T below late events), leaving a late side-path to backlog.

The seam routes event_time < T to the lake and event_time >= T to ClickHouse. A
late event carries an OLD event_time but arrives after the lake has already
committed a T past it:
  * window too small  -> late.event_time < T -> routed to the lagging lake (which
    does not have it yet) -> DROPPED from the seam.
  * conservative window -> T stays below the late event -> it stays on the complete
    ClickHouse side -> counted.

All three tests query at the controlled moment (late event in CH, not yet landed),
which is exactly the catch-up window the watermark must protect.
"""
from __future__ import annotations

import dataclasses
import uuid
from decimal import Decimal

from streaming_lab.events import generator, ground_truth
from streaming_lab.events.schema import ORDER_CREATED, OrderEvent
from streaming_lab.lake.landing_job import LandingJob, read_resume_state
from streaming_lab.realtime import clickhouse as ch
from streaming_lab.query.seam import seam_query

N_NORMAL = 15_000
LATENESS = 5_000  # how far behind the max the late event's event_time is


def _late_event(event_time_ms: int) -> OrderEvent:
    return OrderEvent(
        event_id=str(uuid.uuid4()),
        order_id=str(uuid.uuid4()),
        event_type=ORDER_CREATED,
        amount=Decimal("99.00"),
        user_id=1,
        event_time_ms=event_time_ms,
    )


def _append_ground_truth(event: OrderEvent, path: str) -> None:
    with open(path, "a") as f:
        f.write(event.to_json() + "\n")


def _setup_with_late_event(env, window_ms: int) -> tuple:
    """Produce + land N_NORMAL events with the given window, then produce one late
    event WITHOUT landing it. Returns (cfg, late_event)."""
    cfg = dataclasses.replace(env.cfg, lateness_window_ms=window_ms)
    events = generator.build_events(N_NORMAL, seed=5, cfg=cfg)
    generator.write_ground_truth(events, cfg.ground_truth_path)
    generator.produce(events, cfg)
    LandingJob(cfg).run(idle_exit_ms=4000)  # land normal events -> T advances

    max_et = max(e.event_time_ms for e in events)
    late = _late_event(max_et - LATENESS)
    generator.produce([late], cfg)
    _append_ground_truth(late, cfg.ground_truth_path)
    ch.wait_for_count(env.ch_client, len(events) + 1, cfg)  # CH sees the late event
    return cfg, late


def test_late_event_dropped_when_window_too_small(env):
    # window (1000) < lateness (5000): the late event falls below T.
    cfg, late = _setup_with_late_event(env, window_ms=1000)
    result = seam_query(env.catalog, env.ch_client, cfg)
    gt = ground_truth.compute(cfg.ground_truth_path, result.watermark_t_ms)

    # the late event is on the lake side of the seam...
    assert result.watermark_t_ms > late.event_time_ms
    # ...but the lake never landed it -> exactly one event dropped. Failure is real.
    assert result.count == gt.count - 1
    assert result.count != gt.count


def test_late_event_covered_by_conservative_window(env):
    # window (8000) > lateness (5000): the larger window keeps T below the late event.
    cfg, late = _setup_with_late_event(env, window_ms=8000)
    result = seam_query(env.catalog, env.ch_client, cfg)
    gt = ground_truth.compute(cfg.ground_truth_path, result.watermark_t_ms)

    # the late event is on the ClickHouse side (which has it) -> nothing dropped.
    assert result.watermark_t_ms <= late.event_time_ms
    assert result.lake_count > 0 and result.ch_count > 0  # non-degenerate seam
    assert result.count == gt.count


def test_diagnostic_surfaces_lateness_exceeding_window(env):
    # With a too-small window, landing the late event records observed lateness,
    # which exceeds W -> the signal that the conservative static window is too small.
    cfg, late = _setup_with_late_event(env, window_ms=1000)
    LandingJob(cfg).run(idle_exit_ms=4000)  # now land the late event too
    st = read_resume_state(cfg)
    assert st.observed_max_lateness_ms >= LATENESS
    assert st.observed_max_lateness_ms > cfg.lateness_window_ms  # W is too small
