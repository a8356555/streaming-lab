"""Chaos scenario 2: duplicate events (producer retry).

An important, honest distinction: offset-in-snapshot gives exactly-once *Kafka
processing* (a crash never double-writes), but it does NOT make the pipeline
idempotent against PRODUCER-level duplicates -- the same event_id produced twice
is two legitimate Kafka records, both consumed and landed. The correct metric
dedups by event_id (query-time dedup here; storage compaction/merge is backlog).

Bidirectional: the raw row count over-counts (failure is real); the distinct
event_id count recovers ground truth (the fix).
"""
from __future__ import annotations

from streaming_lab.chaos.injectors import inject_duplicates
from streaming_lab.events import generator, ground_truth
from streaming_lab.lake.landing_job import LandingJob

from conftest import lake_dup_stats

N = 20_000
DUPS = 2_000


def test_duplicates_overcount_without_dedup(env):
    cfg = env.cfg
    original = generator.build_events(N, seed=3, cfg=cfg)
    with_dups, manifest = inject_duplicates(original, count=DUPS, seed=3)

    # ground truth is the ORIGINAL set -- duplicates are not new events.
    generator.write_ground_truth(original, cfg.ground_truth_path)
    generator.produce(with_dups, cfg)
    LandingJob(cfg).run(idle_exit_ms=4000)

    gt = ground_truth.compute(cfg.ground_truth_path, 0)
    total, distinct = lake_dup_stats(env.catalog, cfg)

    # producer retries land as extra rows -> raw count over-counts. Failure is real.
    assert total == gt.count + len(manifest.injected_event_ids)
    assert total > gt.count

    # dedup by event_id recovers the correct count -- the fix.
    assert distinct == gt.count
