"""S16: during a deploy the old and the new landing job run at the same time.

Both start from the same snapshot, so both read the same records. The consumer group does
not keep them apart, because the job assigns its partitions itself. Iceberg refuses the
second commit: its parent snapshot is no longer the current one. Wrong setup: the job
answers with the usual retry, loads the table again and appends its batch once more.
Right setup: the refused job stops, and the next start reads the offsets of the winner.
"""
from __future__ import annotations

import dataclasses

import pytest
from pyiceberg.exceptions import CommitFailedException

from streaming_lab.events import generator, ground_truth
from streaming_lab.lake.landing_job import LandingJob, read_resume_state

from chaos_helpers import lake_totals, produce_to_partitions

N = 200


class RetryingJob(LandingJob):
    """The wrong setup: a refused commit is tried again on the newest table."""

    def _commit_batch(self, batch, unreadable):
        try:
            super()._commit_batch(batch, unreadable)
        except CommitFailedException:
            self.tbl.refresh()
            super()._commit_batch(batch, unreadable)


@pytest.fixture
def cfg(env):
    """A batch closes after exactly N records."""
    return dataclasses.replace(env.cfg, batch_max_events=N, batch_max_seconds=999.0)


def _produce(cfg, events) -> None:
    produce_to_partitions(cfg, [(i % cfg.num_partitions, e.to_json().encode()) for i, e in enumerate(events)])


def _truth(cfg, events):
    generator.write_ground_truth(events, cfg.ground_truth_path)
    return ground_truth.compute(cfg.ground_truth_path, 2**62)


def test_wrong_retry_on_the_newest_table_stores_the_batch_twice(env, cfg):
    events = generator.build_events(N, seed=5, cfg=cfg)
    _produce(cfg, events)
    old, new = RetryingJob(cfg), RetryingJob(cfg)  # both start before either commits
    assert old.run(max_batches=1) == new.run(max_batches=1) == 1

    truth = _truth(cfg, events)
    rows, ids, gmv = lake_totals(env.catalog, cfg)
    print("\nWRONG rows", rows, "gmv", gmv, "truth", truth.gmv)
    assert (rows, ids, gmv) == (2 * N, truth.event_ids_below_t, 2 * truth.gmv)


def test_right_the_second_job_stops_and_the_next_start_goes_on(env, cfg):
    events = generator.build_events(3 * N, seed=5, cfg=cfg)
    _produce(cfg, events[:N])
    assert LandingJob(cfg).run(max_batches=1) == 1

    _produce(cfg, events[N : 2 * N])
    old, new = LandingJob(cfg), LandingJob(cfg)
    assert old.run(max_batches=1) == 1
    with pytest.raises(CommitFailedException, match="branch main has changed"):
        new.run(max_batches=1)
    assert lake_totals(env.catalog, cfg)[0] == 2 * N
    assert read_resume_state(cfg).offsets == old.state.offsets

    _produce(cfg, events[2 * N :])
    assert LandingJob(cfg).run(max_batches=1) == 1
    truth = _truth(cfg, events)
    assert lake_totals(env.catalog, cfg) == (3 * N, truth.event_ids_below_t, truth.gmv)
