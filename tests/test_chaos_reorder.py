"""Chaos scenario 3: out-of-order arrival (partition skew).

Scope, stated honestly: this is an END-TO-END check that reordered ARRIVAL (event
time no longer monotonic with offset) does not corrupt the correct pipeline at
steady state -- the per-partition-min watermark + full drain still yields exact
count/GMV. The claim that a GLOBAL-max watermark would drop slow-partition data is
proven by test_watermark_unit (a unit test), not here; the full dynamic
skew-induced T-safety window is deferred to Phase 3.
"""
from __future__ import annotations

from streaming_lab.chaos.injectors import inject_reorder
from streaming_lab.events import generator, ground_truth
from streaming_lab.lake.landing_job import LandingJob
from streaming_lab.realtime import clickhouse as ch
from streaming_lab.query.seam import seam_query

from conftest import lake_dup_stats

N = 20_000


def test_reordered_arrival_preserves_correctness(env):
    cfg = env.cfg
    original = generator.build_events(N, seed=8, cfg=cfg)
    reordered, manifest = inject_reorder(original, fraction=0.3, seed=8)
    assert manifest.params["moved"] > 0  # reorder actually happened

    # same event set, different arrival order -> ground truth is unchanged.
    generator.write_ground_truth(reordered, cfg.ground_truth_path)
    generator.produce(reordered, cfg)
    LandingJob(cfg).run(idle_exit_ms=4000)
    ch.wait_for_count(env.ch_client, len(reordered), cfg, timeout_s=120)

    result = seam_query(env.catalog, env.ch_client, cfg)
    gt = ground_truth.compute(cfg.ground_truth_path, result.watermark_t_ms)

    # correct pipeline stays exact under reordered arrival.
    assert result.lake_count > 0 and result.ch_count > 0
    assert result.count == gt.count
    assert result.gmv == gt.gmv

    # and the lake is complete + duplicate-free.
    total, distinct = lake_dup_stats(env.catalog, cfg)
    assert total == distinct == gt.count
