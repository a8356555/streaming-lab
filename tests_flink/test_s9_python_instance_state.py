"""S9: a value kept in a Python attribute is gone after a restore.

The job reports each hour's revenue next to the previous hour's. The wrong version
remembers the previous hour in self.last_revenue, the pattern of
self.last_window_count in _materials/flink-reference/jobs/realtime_metrics_job.py.
A savepoint does not contain Python attributes, so the restored job starts with an
empty one. The right version keeps the value in Flink keyed state, which the
savepoint does contain.
"""
from __future__ import annotations

from decimal import Decimal


def _run(lab, prev_hour: str):
    job = lab.start(prev_hour=prev_hour)
    lab.send(lab.order(0, 10, "100.00"), lab.order(1, 10, "40.00"), lab.order(2, 5, "5.00"))
    lab.wait_hour(1)  # gate: hours 0 and 1 are written, so the job has a previous hour
    savepoint = lab.savepoint(job)
    lab.cancel(job)

    lab.start(restore_from=savepoint, prev_hour=prev_hour)
    lab.send(lab.order(2, 30, "60.00"), lab.order(3, 1, "80.00"))
    lab.wait_hour(2)  # first hour written after the restore
    return {r.hour: r for r in lab.rows()}


def test_wrong_python_attribute_is_empty_after_restore(lab):
    rows = _run(lab, "instance")
    truth = lab.truth()
    assert [rows[h].revenue for h in (0, 1, 2)] == [truth[0], truth[1], truth[2]]
    assert rows[1].prev_revenue == truth[0]  # works while the process lives
    assert rows[2].prev_revenue is None  # should be 40.00
    assert truth[1] == Decimal("40.00")


def test_right_flink_keyed_state_survives_restore(lab):
    rows = _run(lab, "state")
    truth = lab.truth()
    assert [rows[h].revenue for h in (0, 1, 2)] == [truth[0], truth[1], truth[2]]
    assert rows[1].prev_revenue == truth[0]
    assert rows[2].prev_revenue == truth[1] == Decimal("40.00")
