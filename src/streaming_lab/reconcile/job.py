"""Reconciliation job: CH vs Iceberg on a closed window, alert on drift.

The highest-ROI safety net (SPEC db-warehouse §4 solution D): on a settled window
(simulating D-2), compute the same core metrics on both layers and alert when they
diverge past a threshold. Paired with drift injection it makes a one-sided bugfix
visible the day it lands -- the same pattern as Netflix's data auditor / Airbnb's
data-quality checks.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal

import duckdb
from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan

from streaming_lab.config import CONFIG, Config

DEFAULT_THRESHOLD = 0.001  # 0.1%


@dataclass(frozen=True)
class ReconAlert:
    metric: str
    ch_value: Decimal
    lake_value: Decimal
    diff_pct: float
    threshold: float


@dataclass(frozen=True)
class ReconResult:
    window_start_ms: int
    window_end_ms: int
    metrics: dict            # metric -> {"ch":..., "lake":..., "diff_pct":...}
    alerts: tuple[ReconAlert, ...]


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat()


def _lake_metrics(catalog, cfg: Config, start_ms: int, end_ms: int) -> tuple[int, Decimal]:
    tbl = catalog.load_table(cfg.orders_identifier)
    row_filter = And(
        GreaterThanOrEqual("event_time", _iso(start_ms)),
        LessThan("event_time", _iso(end_ms)),
    )
    arrow = tbl.scan(row_filter=row_filter).to_arrow()
    con = duckdb.connect()
    con.register("lake_arrow", arrow)
    row = con.execute(
        "SELECT count(*), "
        "sum(CASE WHEN event_type='order_created' THEN amount ELSE -amount END) "
        "FROM lake_arrow"
    ).fetchone()
    con.close()
    return int(row[0]), (Decimal(str(row[1])) if row[1] is not None else Decimal(0))


def _ch_metrics(ch_client, cfg: Config, start_ms: int, end_ms: int) -> tuple[int, Decimal]:
    lo = f"toDateTime64({start_ms}/1000.0, 3, 'UTC')"
    hi = f"toDateTime64({end_ms}/1000.0, 3, 'UTC')"
    row = ch_client.query(
        f"SELECT count(), sum(if(event_type='order_created', amount, -amount)) "
        f"FROM {cfg.ch_orders_table} WHERE event_time >= {lo} AND event_time < {hi}"
    ).result_rows[0]
    return int(row[0]), (Decimal(str(row[1])) if row[1] is not None else Decimal(0))


def _diff_pct(ch: Decimal, lake: Decimal) -> float:
    if lake == 0:
        return 0.0 if ch == 0 else 1.0
    return float(abs(ch - lake) / abs(lake))


def reconcile(
    catalog,
    ch_client,
    cfg: Config = CONFIG,
    *,
    window_start_ms: int,
    window_end_ms: int,
    threshold: float = DEFAULT_THRESHOLD,
) -> ReconResult:
    lake_count, lake_gmv = _lake_metrics(catalog, cfg, window_start_ms, window_end_ms)
    ch_count, ch_gmv = _ch_metrics(ch_client, cfg, window_start_ms, window_end_ms)

    metrics = {
        "count": {"ch": ch_count, "lake": lake_count, "diff_pct": _diff_pct(Decimal(ch_count), Decimal(lake_count))},
        "gmv": {"ch": ch_gmv, "lake": lake_gmv, "diff_pct": _diff_pct(ch_gmv, lake_gmv)},
    }
    alerts = tuple(
        ReconAlert(
            metric=name,
            ch_value=Decimal(m["ch"]),
            lake_value=Decimal(m["lake"]),
            diff_pct=m["diff_pct"],
            threshold=threshold,
        )
        for name, m in metrics.items()
        if m["diff_pct"] > threshold
    )
    return ReconResult(window_start_ms, window_end_ms, metrics, alerts)
