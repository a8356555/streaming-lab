"""Chaos scenario 4 (the killer): naive vs correct under an identical crash.

Same events, same deterministic crash point (a real SIGKILL fired after N records
are read), two landing paths:
  * correct = offset-in-snapshot (Phase 1 LandingJob)
  * naive   = consumer-group offset committed separately from the data write

The difference that matters is commit order: the naive path commits progress before
the data, the correct path commits both at once. At the crash point the correct path
has advanced no offset (offsets ride with the data), so it re-reads and loses
nothing. The naive path has already committed the group offset for records it
never wrote, so recovery skips them -> permanent loss.

Bidirectional assertions (the verify lesson): naive MUST lose data (!= ground
truth); correct MUST be exact.
"""
from __future__ import annotations

from streaming_lab.events import generator, ground_truth

from chaos_helpers import run_clean, run_with_fault
from conftest import landing_subprocess_env, table_dup_stats

# Data append is time-only and effectively never fires before the fault, so at the
# crash point nothing has been written by either path.
BATCH_ENV = {"BATCH_MAX_EVENTS": "10000000", "BATCH_MAX_SECONDS": "999"}
FAULT_AFTER = 20_000  # records read before the crash


def test_naive_loses_correct_survives_under_crash(env):
    cfg = env.cfg
    gen = generator.generate_and_produce(50_000, seed=7, cfg=cfg)
    gt = ground_truth.compute(cfg.ground_truth_path, 0)
    assert gt.count == gen.total

    run_env = {**landing_subprocess_env(cfg), **BATCH_ENV}

    # correct path: crash after FAULT_AFTER reads, then a clean run to completion.
    rc = run_with_fault("streaming_lab.lake.landing_job", run_env, fault_crash_after=FAULT_AFTER)
    assert rc < 0  # died by signal (SIGKILL), not a clean exit
    run_clean("streaming_lab.lake.landing_job", run_env)
    correct_total, correct_distinct = table_dup_stats(env.catalog, cfg.orders_identifier)

    # naive path: identical crash point, then a clean run to completion.
    run_with_fault("streaming_lab.naive_mode.naive_landing_job", run_env, fault_crash_after=FAULT_AFTER)
    run_clean("streaming_lab.naive_mode.naive_landing_job", run_env)
    naive_total, _ = table_dup_stats(env.catalog, cfg.naive_orders_identifier)

    print(
        f"\nKILLER: gt={gt.count} correct={correct_total} naive={naive_total} "
        f"naive_lost={gt.count - naive_total} ({100*(gt.count-naive_total)/gt.count:.1f}%)"
    )

    # correct: no loss, no duplication.
    assert correct_total == gt.count
    assert correct_distinct == gt.count

    # naive: PERMANENT LOSS -- the assertion is the whole point (must actually fail).
    assert naive_total < gt.count, (
        f"naive path did not lose data (naive={naive_total}, gt={gt.count}); "
        "the dual-write bug failed to manifest -- test has no teeth"
    )
