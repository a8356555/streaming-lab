"""S6: an order arrives after its hour was closed.

Flink closes hour 0 when it reads an order from hour 1. The test waits until the
hour-0 row is in the sink, then sends one more order stamped inside hour 0.
"""
from __future__ import annotations

from decimal import Decimal

import pytest

LATE_AMOUNT = Decimal("25.00")


def _run(lab, **switches):
    lab.start(**switches)
    lab.send(lab.order(0, 10, "100.00"), lab.order(0, 20, "50.00"), lab.order(1, 5, "30.00"))
    lab.wait_hour(0)  # gate: hour 0 is closed and its row is in the sink
    late = lab.order(0, 59, str(LATE_AMOUNT))
    lab.send(late, lab.order(2, 1, "10.00"))
    lab.wait_hour(1)  # the job read the late order before the order that closed hour 1
    return late


def test_wrong_late_order_is_dropped_without_a_trace(lab):
    _run(lab)
    truth = lab.truth()
    assert truth[0] == Decimal("175.00")
    assert [r.hour for r in lab.rows()] == [0, 1]  # hour 0 was written once
    assert lab.revenue(0) == truth[0] - LATE_AMOUNT == Decimal("150.00")
    assert lab.rows("late") == []


def test_right_late_order_goes_to_side_output(lab):
    late = _run(lab, late_side_output=True)
    late_rows = lab.wait_rows("the late order", lambda rs: len(rs) >= 1, kind="late")
    truth = lab.truth()
    assert [(r.event_id, r.hour, r.revenue) for r in late_rows] == [(late.event_id, 0, LATE_AMOUNT)]
    assert lab.revenue(0) == Decimal("150.00")
    assert lab.revenue(0) + sum(r.revenue for r in late_rows) == truth[0] == Decimal("175.00")
