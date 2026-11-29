"""Paired, no-lookahead comparison of delta filters against a fixed baseline trade list."""
from __future__ import annotations

import random
from bisect import bisect_right
from dataclasses import asdict, dataclass
from math import isfinite
from statistics import mean
from typing import Iterable, Optional

from orderflow_system.analytics.delta_confluences import DeltaConfluence


@dataclass(frozen=True, slots=True)
class BaselineTrade:
    """One already-executed baseline trade; its exit and R outcome never change in this study."""

    trade_id: str
    timestamp_ms: int
    direction: str
    r_multiple: float


@dataclass(frozen=True, slots=True)
class OverlayMetrics:
    name: str
    trades: int
    wins: int
    losses: int
    win_rate_pct: Optional[float]
    expectancy_r: Optional[float]
    profit_factor: Optional[float]
    net_r: float
    max_drawdown_r: float
    expectancy_ci95_low: Optional[float]
    expectancy_ci95_high: Optional[float]


def _bootstrap_ci(values: list[float], samples: int, seed: int) -> tuple[Optional[float], Optional[float]]:
    if len(values) < 2 or samples <= 0:
        return None, None
    rng = random.Random(seed)
    n = len(values)
    means = sorted(mean(rng.choices(values, k=n)) for _ in range(samples))
    low_index = int(0.025 * (samples - 1))
    high_index = int(0.975 * (samples - 1))
    return means[low_index], means[high_index]


def _paired_delta_ci(
    baseline: list[BaselineTrade], selected_ids: set[str], samples: int, seed: int
) -> tuple[Optional[float], Optional[float]]:
    if len(baseline) < 2 or samples <= 0:
        return None, None
    rng = random.Random(seed)
    n = len(baseline)
    deltas: list[float] = []
    for _ in range(samples):
        draw = rng.choices(baseline, k=n)
        selected = [float(trade.r_multiple) for trade in draw if trade.trade_id in selected_ids]
        if selected:
            deltas.append(mean(selected) - mean(float(trade.r_multiple) for trade in draw))
    if len(deltas) < max(20, int(samples * 0.8)):
        return None, None
    deltas.sort()
    return deltas[int(0.025 * (len(deltas) - 1))], deltas[int(0.975 * (len(deltas) - 1))]


def _metrics(name: str, trades: list[BaselineTrade], *,
             bootstrap_samples: int, seed: int) -> OverlayMetrics:
    ordered = sorted(trades, key=lambda trade: (trade.timestamp_ms, trade.trade_id))
    values = [float(trade.r_multiple) for trade in ordered]
    wins = sum(value > 0 for value in values)
    losses = sum(value < 0 for value in values)
    gross_profit = sum(value for value in values if value > 0)
    gross_loss = abs(sum(value for value in values if value < 0))
    equity = peak = max_drawdown = 0.0
    for value in values:
        equity += value
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, peak - equity)
    ci_low, ci_high = _bootstrap_ci(values, bootstrap_samples, seed)
    count = len(values)
    return OverlayMetrics(
        name=name,
        trades=count,
        wins=wins,
        losses=losses,
        win_rate_pct=(wins / count * 100.0) if count else None,
        expectancy_r=mean(values) if values else None,
        profit_factor=(gross_profit / gross_loss) if gross_loss > 0 else None,
        net_r=sum(values),
        max_drawdown_r=max_drawdown,
        expectancy_ci95_low=ci_low,
        expectancy_ci95_high=ci_high,
    )


def compare_delta_overlays(
    baseline_trades: Iterable[BaselineTrade],
    confluences: Iterable[DeltaConfluence],
    *,
    expected_source_id: str,
    expected_instrument: str,
    max_age_ms: int = 300_000,
    oos_start_ms: Optional[int] = None,
    bootstrap_samples: int = 2_000,
    seed: int = 42,
    overlay_names: Optional[Iterable[str]] = None,
) -> dict[str, object]:
    """Filter an unchanged baseline trade list by each delta reading independently.

    A confluence is usable only when it is from the expected source/instrument, has the same
    direction as the baseline trade, and its completed-bar close timestamp is at or before the
    trade timestamp and no older than max_age_ms. No entry, exit, stop, target or R value changes.
    """
    if not expected_source_id or not expected_instrument:
        raise ValueError("expected source_id and instrument are required")
    if max_age_ms <= 0:
        raise ValueError("max_age_ms must be positive")

    trades = list(baseline_trades)
    if not trades:
        raise ValueError("baseline trade list is empty")
    seen_ids: set[str] = set()
    for trade in trades:
        if not trade.trade_id or trade.trade_id in seen_ids:
            raise ValueError("baseline trades require unique stable trade IDs")
        seen_ids.add(trade.trade_id)
        if int(trade.timestamp_ms) <= 0:
            raise ValueError("baseline trade timestamp must be positive UTC epoch milliseconds")
        if trade.direction.upper() not in ("BUY", "SELL"):
            raise ValueError("baseline trade direction must be BUY or SELL")
        if not isfinite(float(trade.r_multiple)):
            raise ValueError("baseline R multiple must be finite")

    events = list(confluences)
    by_key: dict[tuple[str, str], list[DeltaConfluence]] = {}
    for event in events:
        if event.source_id != expected_source_id or event.instrument != expected_instrument:
            raise ValueError("confluence source/instrument does not match the requested study")
        if event.direction not in ("BUY", "SELL") or int(event.timestamp_ms) <= 0:
            raise ValueError("invalid confluence direction or timestamp")
        by_key.setdefault((event.name, event.direction), []).append(event)

    event_times: dict[tuple[str, str], list[int]] = {}
    for key, rows in by_key.items():
        rows.sort(key=lambda event: event.timestamp_ms)
        event_times[key] = [event.timestamp_ms for event in rows]

    def matched(trade: BaselineTrade, name: str) -> bool:
        direction = trade.direction.upper()
        key = (name, direction)
        rows = by_key.get(key)
        if not rows:
            return False
        times = event_times[key]
        index = bisect_right(times, int(trade.timestamp_ms)) - 1
        if index < 0:
            return False
        age = int(trade.timestamp_ms) - times[index]
        return 0 <= age <= max_age_ms

    names = sorted({event.name for event in events} | set(overlay_names or ()))
    baseline_full = asdict(_metrics(
        "baseline", trades, bootstrap_samples=bootstrap_samples, seed=seed))
    result: dict[str, object] = {
        "source_id": expected_source_id,
        "instrument": expected_instrument,
        "max_age_ms": max_age_ms,
        "oos_start_ms": oos_start_ms,
        "method": "paired baseline-trade filter; unchanged exits and R outcomes",
        "baseline": baseline_full,
        "overlays": {},
    }
    baseline_periods = {"full": baseline_full}
    baseline_trade_periods = {"full": trades}
    if oos_start_ms is not None:
        baseline_development = [trade for trade in trades if trade.timestamp_ms < oos_start_ms]
        baseline_oos = [trade for trade in trades if trade.timestamp_ms >= oos_start_ms]
        baseline_trade_periods["development"] = baseline_development
        baseline_trade_periods["out_of_sample"] = baseline_oos
        baseline_periods["development"] = asdict(_metrics(
            "baseline", baseline_development, bootstrap_samples=bootstrap_samples, seed=seed + 1000))
        baseline_periods["out_of_sample"] = asdict(_metrics(
            "baseline", baseline_oos, bootstrap_samples=bootstrap_samples, seed=seed + 2000))
        result["baseline_development"] = baseline_periods["development"]
        result["baseline_out_of_sample"] = baseline_periods["out_of_sample"]

    def comparison(
        overlay: dict[str, object], baseline: dict[str, object],
        overlay_trades: list[BaselineTrade], baseline_trades: list[BaselineTrade],
        bootstrap_seed: int,
    ) -> dict[str, Optional[float]]:
        base_count = int(baseline["trades"])
        overlay_count = int(overlay["trades"])
        base_expectancy = baseline["expectancy_r"]
        overlay_expectancy = overlay["expectancy_r"]
        ci_low, ci_high = _paired_delta_ci(
            baseline_trades, {trade.trade_id for trade in overlay_trades},
            bootstrap_samples, bootstrap_seed)
        return {
            "trade_retention_pct": (overlay_count / base_count * 100.0) if base_count else None,
            "delta_expectancy_r": (
                float(overlay_expectancy) - float(base_expectancy)
                if overlay_expectancy is not None and base_expectancy is not None else None),
            "delta_net_r": float(overlay["net_r"]) - float(baseline["net_r"]),
            "paired_delta_expectancy_ci95_low": ci_low,
            "paired_delta_expectancy_ci95_high": ci_high,
        }

    overlays: dict[str, object] = {}
    for offset, name in enumerate(names, start=1):
        selected = [trade for trade in trades if matched(trade, name)]
        full = asdict(_metrics(
            name, selected, bootstrap_samples=bootstrap_samples, seed=seed + offset))
        item: dict[str, object] = {
            "full": full,
            "full_vs_baseline": comparison(
                full, baseline_periods["full"], selected, baseline_trade_periods["full"],
                seed + offset + 3000),
        }
        if oos_start_ms is not None:
            development = [trade for trade in selected if trade.timestamp_ms < oos_start_ms]
            out_of_sample = [trade for trade in selected if trade.timestamp_ms >= oos_start_ms]
            development_metrics = asdict(_metrics(
                name, development, bootstrap_samples=bootstrap_samples, seed=seed + offset + 1000))
            oos_metrics = asdict(_metrics(
                name, out_of_sample, bootstrap_samples=bootstrap_samples, seed=seed + offset + 2000))
            item["development"] = development_metrics
            item["development_vs_baseline"] = comparison(
                development_metrics, baseline_periods["development"], development,
                baseline_trade_periods["development"], seed + offset + 4000)
            item["out_of_sample"] = oos_metrics
            item["out_of_sample_vs_baseline"] = comparison(
                oos_metrics, baseline_periods["out_of_sample"], out_of_sample,
                baseline_trade_periods["out_of_sample"], seed + offset + 5000)
        overlays[name] = item
    result["overlays"] = overlays
    return result
