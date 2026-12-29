"""Chaos scenario 3: out-of-order arrival and one partition behind the others.

Two checks on the real pipeline:
  * Reordered arrival (event time no longer follows the offset) leaves count and GMV
    exact once everything is landed.
  * One partition is behind: BEHIND of its orders are in ClickHouse and not yet in the
    lake. A watermark taken from the global maximum passes them, so the seam looks for
    them in the lake and misses them. The per-partition minimum stays below them.

The skew is placed by hand: the test chooses the partition of each order and produces
the last orders of the slow partition only after the landing job has stopped.
"""
from __future__ import annotations

import dataclasses
from decimal import Decimal

from streaming_lab.chaos.injectors import inject_reorder
from streaming_lab.events import generator, ground_truth
from streaming_lab.lake.landing_job import LandingJob
from streaming_lab.realtime import clickhouse as ch
from streaming_lab.query.seam import seam_query

from chaos_helpers import produce_to_partitions
from conftest import lake_dup_stats

N = 20_000
SLOW = 1  # the partition that is behind
BEHIND = 500  # its orders that are not landed yet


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


def _setup_with_partition_behind(env, *, global_max: bool):
    """Land all orders except BEHIND orders of partition SLOW. ClickHouse has them all."""
    cfg = dataclasses.replace(env.cfg, watermark_global_max=global_max)
    events = generator.build_events(N, seed=9, cfg=cfg)
    generator.write_ground_truth(events, cfg.ground_truth_path)
    fast = [p for p in range(cfg.num_partitions) if p != SLOW]

    # The first half goes to all partitions. In the third quarter every tenth order goes
    # to SLOW and is held back; everything else goes to the other partitions.
    landed, behind = [], []
    for i, e in enumerate(events):
        if i < N // 2:
            landed.append((i % cfg.num_partitions, e))
        elif i < N * 3 // 4 and i % 10 == 0:
            behind.append((SLOW, e))
        else:
            landed.append((fast[i % len(fast)], e))
    assert len(behind) == BEHIND

    produce_to_partitions(cfg, [(p, e.to_json().encode()) for p, e in landed])
    LandingJob(cfg).run(idle_exit_ms=4000)
    produce_to_partitions(cfg, [(p, e.to_json().encode()) for p, e in behind])
    assert ch.wait_for_count(env.ch_client, N, cfg, timeout_s=120) == N
    return cfg, [e for _, e in behind]


def test_wrong_global_max_watermark_misses_the_slow_partition(env):
    cfg, behind = _setup_with_partition_behind(env, global_max=True)
    result = seam_query(env.catalog, env.ch_client, cfg)
    gt = ground_truth.compute(cfg.ground_truth_path, result.watermark_t_ms)

    # T has passed every order that is still on its way to the lake.
    assert result.watermark_t_ms > max(e.event_time_ms for e in behind)
    assert gt.count == N
    assert result.count == gt.count - BEHIND
    assert result.gmv == gt.gmv - sum((e.gmv_delta() for e in behind), Decimal(0))
    assert result.gmv != gt.gmv

    # Once the slow partition has caught up the figure is right again.
    LandingJob(cfg).run(idle_exit_ms=4000)
    caught_up = seam_query(env.catalog, env.ch_client, cfg)
    assert (caught_up.count, caught_up.gmv) == (gt.count, gt.gmv)


def test_right_per_partition_min_watermark_stays_behind_the_slow_partition(env):
    cfg, behind = _setup_with_partition_behind(env, global_max=False)
    result = seam_query(env.catalog, env.ch_client, cfg)
    gt = ground_truth.compute(cfg.ground_truth_path, result.watermark_t_ms)

    assert result.watermark_t_ms <= min(e.event_time_ms for e in behind)
    assert result.lake_count > 0 and result.ch_count > 0
    assert (result.count, result.gmv) == (gt.count, gt.gmv)
    assert gt.count == N
