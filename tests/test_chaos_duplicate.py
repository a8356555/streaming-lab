"""Chaos scenario 2: duplicate events (producer retry).

An honest distinction: offset-in-snapshot gives exactly-once *Kafka processing*
(a crash never double-writes), but it does NOT make the pipeline idempotent
against PRODUCER-level duplicates -- the same event_id produced twice is two
legitimate Kafka records, both consumed and landed. The duplicates land as extra
rows in storage; the SEAM QUERY dedups by event_id so the reported count/GMV are
exactly-once.

Bidirectional, asserted through the REAL SUT path (seam_query, not a test helper):
storage over-counts (failure is real); the seam's event_id dedup recovers ground
truth. Removing the dedup in seam.py / clickhouse.py turns this red.
"""
from __future__ import annotations

from streaming_lab.chaos.injectors import inject_duplicates
from streaming_lab.events import generator, ground_truth
from streaming_lab.lake.landing_job import LandingJob
from streaming_lab.realtime import clickhouse as ch
from streaming_lab.query.seam import seam_query

from conftest import lake_dup_stats

N = 20_000
DUPS = 2_000


def test_duplicates_overcount_storage_but_seam_dedups(env):
    cfg = env.cfg
    original = generator.build_events(N, seed=3, cfg=cfg)
    with_dups, manifest = inject_duplicates(original, count=DUPS, seed=3)

    # ground truth is the ORIGINAL set -- duplicates are not new events.
    generator.write_ground_truth(original, cfg.ground_truth_path)
    generator.produce(with_dups, cfg)
    LandingJob(cfg).run(idle_exit_ms=4000)
    ch.wait_for_count(env.ch_client, len(with_dups), cfg, timeout_s=120)

    gt = ground_truth.compute(cfg.ground_truth_path, 0)

    # storage physically over-counts by the dup count -- the failure is real.
    total, _distinct = lake_dup_stats(env.catalog, cfg)
    assert total == gt.count + len(manifest.injected_event_ids)
    assert total > gt.count

    # the REAL seam query dedups by event_id -> exactly-once count AND GMV.
    result = seam_query(env.catalog, env.ch_client, cfg)
    assert result.lake_count > 0 and result.ch_count > 0
    assert result.count == gt.count
    assert result.gmv == gt.gmv
