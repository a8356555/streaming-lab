"""Baseline for S7 and S9: a savepoint, a cancel and a restore lose and repeat nothing
when no order is read between the savepoint and the cancel.

A savepoint is a snapshot of the job's state (here: the orders already collected
for the open hour, and the position in the input topic) written on request.
"""
from __future__ import annotations

from decimal import Decimal


def test_savepoint_cancel_restore_continues_where_it_stopped(lab):
    job = lab.start()
    lab.send(lab.order(0, 10, "100.00"), lab.order(1, 5, "30.00"))
    lab.wait_hour(0)  # both orders are read; the hour-1 order sits in window state
    savepoint = lab.savepoint(job)
    lab.cancel(job)

    lab.start(restore_from=savepoint)
    lab.send(lab.order(1, 30, "7.50"), lab.order(2, 1, "10.00"))
    lab.wait_hour(1)

    truth = lab.truth()
    # Hour 0 once: the restored job did not read the topic from the start again.
    assert [(r.hour, r.revenue) for r in lab.rows()] == [(0, truth[0]), (1, truth[1])]
    # Hour 1 holds the order read before the savepoint and the one read after.
    assert truth[1] == Decimal("37.50")
