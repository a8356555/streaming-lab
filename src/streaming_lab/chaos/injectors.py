"""Reusable, importable chaos injectors (also data-agent's eval ground truth).

Each injector is a pure function: it takes a list of OrderEvent and returns a NEW
list plus an InjectionManifest recording exactly what it did. It never mutates the
input. The produce order of the returned list is the Kafka arrival order, so
"append at the end" = "arrives later at a higher offset".

The generator still owns producing + the JSONL ground truth; injectors only shape
*what* gets produced, so the ground truth always reflects the post-injection set.
"""
from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from decimal import Decimal

from streaming_lab.config import CONFIG, Config
from streaming_lab.events.schema import ORDER_CREATED, OrderEvent


@dataclass(frozen=True)
class InjectionManifest:
    kind: str                        # "late" | "duplicate" | "reorder"
    injected_event_ids: tuple[str, ...]
    params: dict
    note: str


def _uuid(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128)))


def inject_late(
    events: list[OrderEvent],
    *,
    count: int,
    lateness_ms: int,
    cfg: Config = CONFIG,
    seed: int = 0,
) -> tuple[list[OrderEvent], InjectionManifest]:
    """Append `count` brand-new events whose event_time is `lateness_ms` in the past.

    They arrive last (highest offsets) but carry old event_times, so when
    lateness_ms > W they violate bounded disorder -- the precondition the safe
    watermark relies on.
    """
    rng = random.Random(seed)
    max_et = max(e.event_time_ms for e in events)
    late: list[OrderEvent] = []
    for i in range(count):
        late.append(
            OrderEvent(
                event_id=_uuid(rng),
                order_id=_uuid(rng),
                event_type=ORDER_CREATED,
                amount=(Decimal(rng.randint(1, 50000)) / Decimal(100)).quantize(Decimal("0.01")),
                user_id=rng.randint(1, 1000),
                event_time_ms=max_et - lateness_ms - i,
            )
        )
    manifest = InjectionManifest(
        kind="late",
        injected_event_ids=tuple(e.event_id for e in late),
        params={"count": count, "lateness_ms": lateness_ms, "W": cfg.lateness_window_ms},
        note=f"{count} late events, event_time {lateness_ms}ms behind max, arriving last",
    )
    return events + late, manifest


def inject_duplicates(
    events: list[OrderEvent],
    *,
    count: int,
    seed: int = 0,
) -> tuple[list[OrderEvent], InjectionManifest]:
    """Re-append `count` existing events verbatim (same event_id) -- producer retry.

    The ground truth (JSONL) is the ORIGINAL set; duplicates must NOT change the
    correct count/GMV. A system without dedup will over-count.
    """
    rng = random.Random(seed)
    picked = rng.sample(events, min(count, len(events)))
    manifest = InjectionManifest(
        kind="duplicate",
        injected_event_ids=tuple(e.event_id for e in picked),
        params={"count": len(picked)},
        note=f"{len(picked)} duplicated events (same event_id) re-produced",
    )
    return events + list(picked), manifest


def inject_reorder(
    events: list[OrderEvent],
    *,
    fraction: float,
    seed: int = 0,
) -> tuple[list[OrderEvent], InjectionManifest]:
    """Delay a fraction of early events to the end so arrival order != event_time order."""
    rng = random.Random(seed)
    n = len(events)
    pool = list(range(n // 2)) or list(range(n))
    k = max(1, int(n * fraction))
    idxs = set(rng.sample(pool, min(k, len(pool))))
    delayed = [events[i] for i in sorted(idxs)]
    kept = [e for j, e in enumerate(events) if j not in idxs]
    manifest = InjectionManifest(
        kind="reorder",
        injected_event_ids=tuple(e.event_id for e in delayed),
        params={"fraction": fraction, "moved": len(delayed)},
        note=f"{len(delayed)} events delayed to the tail (out-of-order arrival)",
    )
    return kept + delayed, manifest
