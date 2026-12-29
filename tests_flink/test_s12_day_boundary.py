"""S12: revenue per day for a shop in Taipei, computed with UTC days.

A one-day window without an offset starts at 00:00 UTC, which is 08:00 in Taipei
(UTC+8). Orders the shop took before 08:00 are then reported on the day before. The
right version moves the window start by -8 hours, to midnight in the shop.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from streaming_lab.flink.hourly_revenue_job import DAY_MS, HOUR_MS

from conftest import BASE_MS

TAIPEI = timezone(timedelta(hours=8))
NOV_14, NOV_15, NOV_16 = (date(2023, 11, d) for d in (14, 15, 16))


def _day(ms: int, tz: timezone) -> date:
    return datetime.fromtimestamp(ms / 1000, tz).date()


def _run(lab, tz: timezone, **switches) -> dict[date, Decimal]:
    """Reported revenue per day; tz is the zone in which the windows start at midnight."""
    lab.start(window_ms=DAY_MS, **switches)
    lab.send(
        lab.order(1, 0, "100.00"),  # 07:00 on 15 Nov in Taipei, 23:00 on 14 Nov in UTC
        lab.order(3, 0, "50.00"),  # 09:00 on 15 Nov in Taipei, 01:00 on 15 Nov in UTC
        lab.order(20, 0, "25.00"),  # 02:00 on 16 Nov in Taipei, 18:00 on 15 Nov in UTC
        lab.order(43, 0, "1.00"),  # 01:00 on 17 Nov in Taipei: closes the second day in both
    )
    rows = lab.wait_rows("two closed days", lambda rs: len(rs) >= 2)
    starts = [BASE_MS + r.hour * HOUR_MS for r in rows]
    assert all(datetime.fromtimestamp(s / 1000, tz).hour == 0 for s in starts)
    return {_day(s, tz): r.revenue for s, r in zip(starts, rows)}


def _shop_truth(lab) -> dict[date, Decimal]:
    out: dict[date, Decimal] = defaultdict(Decimal)
    for o in lab.sent:
        out[_day(o.event_time_ms, TAIPEI)] += o.gmv_delta()
    return out


def test_wrong_utc_days_split_the_shop_day(lab):
    reported = _run(lab, timezone.utc)
    truth = _shop_truth(lab)
    assert reported == {NOV_14: Decimal("100.00"), NOV_15: Decimal("75.00")}
    assert truth[NOV_15] == Decimal("150.00") and truth[NOV_16] == Decimal("25.00")
    assert reported[NOV_15] != truth[NOV_15]


def test_right_window_offset_starts_the_day_at_shop_midnight(lab):
    reported = _run(lab, TAIPEI, window_offset_ms=-8 * HOUR_MS)
    truth = _shop_truth(lab)
    assert reported == {NOV_15: truth[NOV_15], NOV_16: truth[NOV_16]}
    assert reported == {NOV_15: Decimal("150.00"), NOV_16: Decimal("25.00")}
