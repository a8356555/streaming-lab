"""S9: a running total kept in a Python attribute starts again after a restore.

The job reports each hour's revenue next to the shop's revenue since midnight. The
wrong version keeps that total in self.last_total, the pattern of
self.last_window_count in _materials/flink-reference/jobs/realtime_metrics_job.py.
A savepoint does not contain Python attributes, so the restored job starts from an
empty total. The right version keeps it in Flink keyed state, which the savepoint
does contain.
"""
from __future__ import annotations

from decimal import Decimal


def _run(lab, day_total: str):
    job = lab.start(day_total=day_total)
    lab.send(lab.order(0, 10, "100.00"), lab.order(1, 10, "40.00"), lab.order(2, 5, "5.00"))
    lab.wait_hour(1)  # gate: hours 0 and 1 are written, so the job holds a total
    savepoint = lab.savepoint(job)
    lab.cancel(job)

    lab.start(restore_from=savepoint, day_total=day_total)
    lab.send(lab.order(2, 30, "60.00"), lab.order(3, 1, "80.00"))
    lab.wait_hour(2)  # first hour written after the restore
    return {r.hour: r for r in lab.rows()}


def test_wrong_python_attribute_restarts_the_total_after_restore(lab):
    rows = _run(lab, "instance")
    truth = lab.truth()  # hours 0 to 2 are 06:00 to 09:00 on one day in the shop
    assert [rows[h].revenue for h in (0, 1, 2)] == [truth[0], truth[1], truth[2]]
    assert rows[1].day_total == truth[0] + truth[1] == Decimal("140.00")  # right while the process lives
    assert truth[0] + truth[1] + truth[2] == Decimal("205.00")
    assert rows[2].day_total == truth[2] == Decimal("65.00")  # the 140.00 before the restore is gone


def test_right_flink_keyed_state_keeps_the_total(lab):
    rows = _run(lab, "state")
    truth = lab.truth()
    assert [rows[h].revenue for h in (0, 1, 2)] == [truth[0], truth[1], truth[2]]
    assert rows[1].day_total == truth[0] + truth[1]
    assert rows[2].day_total == truth[0] + truth[1] + truth[2] == Decimal("205.00")

    # The next shop day starts at 0: hour 18 is 00:00 to 01:00 on 16 November in Taipei.
    lab.send(lab.order(18, 10, "7.00"), lab.order(19, 1, "1.00"))
    lab.wait_hour(18)
    rows = {r.hour: r for r in lab.rows()}
    assert rows[3].day_total == Decimal("285.00")
    assert rows[18].day_total == lab.truth()[18] == Decimal("7.00")
