"""S11: the same order arrives twice before its hour closes.

The job adds both copies to the hour. The sink then holds one row per hour with a sum
in it and no event_id, so the query-time dedup of S2 has nothing to group by. The
right version drops the second copy inside the window, before the sum.
"""
from __future__ import annotations

from decimal import Decimal


def _run(lab, **switches):
    lab.start(**switches)
    first = lab.order(0, 10, "100.00")
    lab.send(first)
    lab.resend(first)
    lab.send(lab.order(1, 5, "30.00"))
    rows = lab.wait_hour(0)  # written once the hour-1 order is read, after both copies
    truth = lab.truth()
    assert truth[0] == Decimal("100.00")
    assert [(r.hour, r.event_id) for r in rows] == [(0, "")]  # one row, no order id left
    return truth


def test_wrong_duplicate_is_added_to_the_hour(lab):
    truth = _run(lab)
    assert lab.revenue(0) == 2 * truth[0] == Decimal("200.00")


def test_right_dedup_inside_the_window(lab):
    truth = _run(lab, dedup_event_id=True)
    assert lab.revenue(0) == truth[0] == Decimal("100.00")
