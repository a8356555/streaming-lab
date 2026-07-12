"""Chaos scenario 5: reconciliation catches one-sided drift.

The reconciliation job compares CH vs the Iceberg lake on a settled window. With a
correct pipeline the two agree (no alert). With a one-sided bug injected into the
CH transformation (cancellations relabelled as creations), CH GMV inflates and the
job must fire a GMV alert -- the curve jumps the day the bug lands.

Bidirectional: no drift -> no alert; drift -> alert (and the failure is real).
"""
from __future__ import annotations

from streaming_lab.events import generator
from streaming_lab.lake.landing_job import LandingJob
from streaming_lab.realtime import clickhouse as ch
from streaming_lab.reconcile.job import reconcile

N = 20_000
WINDOW_START = 1_700_000_000_000
WINDOW_END = WINDOW_START + 5_000_000  # wide enough to cover the whole run


def _produce_land_wait(env, cfg):
    gen = generator.generate_and_produce(N, seed=11, cfg=cfg)
    LandingJob(cfg).run(idle_exit_ms=4000)
    ch.wait_for_count(env.ch_client, gen.total, cfg, timeout_s=120)
    return gen


def test_no_drift_no_alert(env):
    cfg = env.cfg
    _produce_land_wait(env, cfg)
    result = reconcile(
        env.catalog, env.ch_client, cfg,
        window_start_ms=WINDOW_START, window_end_ms=WINDOW_END,
    )
    # both metrics agree within threshold -> no alerts
    assert result.metrics["count"]["diff_pct"] <= 0.001
    assert result.metrics["gmv"]["diff_pct"] <= 0.001
    assert result.alerts == ()


def test_drift_fires_gmv_alert(env):
    cfg = env.cfg
    # inject the one-sided bug into the CH transformation, then feed the pipeline
    ch.create_pipeline(env.ch_client, cfg, drift=True)
    _produce_land_wait(env, cfg)

    result = reconcile(
        env.catalog, env.ch_client, cfg,
        window_start_ms=WINDOW_START, window_end_ms=WINDOW_END,
    )
    alert_metrics = {a.metric for a in result.alerts}
    g = result.metrics["gmv"]
    print(
        f"\nDRIFT: gmv ch={g['ch']} lake={g['lake']} diff_pct={g['diff_pct']*100:.1f}% "
        f"count_diff_pct={result.metrics['count']['diff_pct']*100:.3f}%"
    )

    # count is unchanged by the relabel; GMV drifts and must alert. Failure is real.
    assert "gmv" in alert_metrics
    assert result.metrics["gmv"]["diff_pct"] > 0.001
    assert result.metrics["gmv"]["ch"] > result.metrics["gmv"]["lake"]  # inflated
    assert "count" not in alert_metrics
