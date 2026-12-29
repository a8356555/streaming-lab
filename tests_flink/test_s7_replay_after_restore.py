"""S7: EXACTLY_ONCE checkpointing mode, a sink that only appends, a restore.

The job runs with CheckpointingMode.EXACTLY_ONCE. The only snapshot is one
savepoint taken by the test. After it, the job writes hours 2 and 3. The test then
cancels the job (a clean cancel, not a kill) and restores from the savepoint. The
restored job goes back to the input position stored in the savepoint, reads the
same orders again and writes hours 2 and 3 a second time.
"""
from __future__ import annotations

from decimal import Decimal

import pytest


def _run(lab):
    job = lab.start()
    lab.send(lab.order(0, 10, "100.00"), lab.order(1, 10, "40.00"), lab.order(2, 5, "5.00"))
    lab.wait_hour(1)  # gate: hours 0 and 1 are in the sink before the savepoint
    savepoint = lab.savepoint(job)

    lab.send(lab.order(2, 30, "60.00"), lab.order(3, 10, "80.00"), lab.order(4, 5, "1.00"))
    before_cancel = lab.wait_hour(3)  # gate: hours 2 and 3 were written after the savepoint
    lab.cancel(job)

    lab.start(restore_from=savepoint)
    lab.send(lab.order(5, 1, "2.00"))
    lab.wait_hour(4)  # hour 4 is written after the replayed hours 2 and 3
    return before_cancel


def test_wrong_append_sink_counts_replayed_hours_twice(lab):
    _run(lab)
    truth = lab.truth()
    assert [r.hour for r in lab.rows()] == [0, 1, 2, 3, 2, 3, 4]
    assert lab.revenue(2) == 2 * truth[2] == Decimal("130.00")
    assert lab.revenue(3) == 2 * truth[3] == Decimal("160.00")
    assert lab.revenue(0) == truth[0] and lab.revenue(1) == truth[1]


@pytest.mark.sink("keyed")
def test_right_sink_keyed_by_hour_gives_ground_truth(lab):
    before_cancel = _run(lab)
    truth = lab.truth()
    assert {r.hour: r.revenue for r in lab.rows()} == {h: truth[h] for h in range(5)}
    assert [lab.revenue(h) for h in range(5)] == [truth[h] for h in range(5)]
    assert truth[2] == Decimal("65.00") and truth[3] == Decimal("80.00")
    # The replay did happen: the row kept for hour 2 is a later record than the first one.
    first = {r.hour: r.out_offset for r in before_cancel}
    kept = {r.hour: r.out_offset for r in lab.rows()}
    assert kept[2] > first[2] and kept[3] > first[3]
