"""S8: allowed lateness with a sink that only appends.

Allowed lateness keeps a closed hour for some extra time. A late order inside that
time makes the hour fire again with the new total. The job then has written two
records for the same hour: the first total and the corrected one.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

from streaming_lab.flink.hourly_revenue_job import HOUR_MS


def _run(lab):
    lab.start(allowed_lateness_ms=HOUR_MS)
    lab.send(lab.order(0, 10, "100.00"), lab.order(0, 20, "50.00"), lab.order(1, 5, "30.00"))
    lab.wait_hour(0)  # gate: the first hour-0 row is in the sink
    lab.send(lab.order(0, 59, "25.00"), lab.order(2, 1, "10.00"))
    lab.wait_hour(1)  # hour 1 is written after the second hour-0 record


def test_wrong_append_sink_shows_the_hour_twice(lab):
    _run(lab)
    truth = lab.truth()
    assert [(r.hour, r.revenue) for r in lab.rows()] == [
        (0, Decimal("150.00")),
        (0, Decimal("175.00")),
        (1, Decimal("30.00")),
    ]
    assert truth[0] == Decimal("175.00")
    assert lab.revenue(0) == truth[0] + Decimal("150.00") == Decimal("325.00")


@pytest.mark.sink("keyed")
def test_right_sink_keyed_by_hour_keeps_the_last_row(lab):
    _run(lab)
    truth = lab.truth()
    assert [(r.hour, r.revenue) for r in lab.rows()] == [(0, truth[0]), (1, truth[1])]
    assert lab.revenue(0) == truth[0] == Decimal("175.00")
