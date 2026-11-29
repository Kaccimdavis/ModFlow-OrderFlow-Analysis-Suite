"""Trade-level diagnostics and fixed-rule confluence-combination study.

Replays the same source-isolated classified prints and detector defaults as
run_delta_overlay_study.py. It does not tune thresholds or alter any trade outcome.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
from itertools import combinations
from pathlib import Path
from statistics import mean
from typing import AsyncIterator, Optional

from orderflow_system.analytics.delta_confluences import (
    DeltaBar, DeltaConfluence, aggregate_source_tick_stream,
    detect_delta_absorption_candidate, detect_delta_flip,
    detect_delta_surge, detect_delta_transition,
)
from orderflow_system.atlas.source_replay import SourceTickReplay
from orderflow_system.data.source_store import SourceTick, SourceTickStore

DETECTORS = (
    "delta_flip", "delta_surge", "delta_transition",
    "delta_absorption_candidate",
)


def utc_ms(value: str, label: str) -> int:
    parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"{label} must include Z or an explicit UTC offset")
    return int(parsed.astimezone(timezone.utc).timestamp() * 1000)


def load_trades(path: Path, time_col: str, direction_col: str,
                r_col: str, id_col: str) -> list[dict]:
    trades = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = {time_col, direction_col, r_col, id_col}
        missing = required.difference(reader.fieldnames or [])
        if missing:
            raise ValueError(f"CSV missing columns: {', '.join(sorted(missing))}")
        for row_num, row in enumerate(reader, 1):
            direction = row[direction_col].strip().upper()
            direction = {"LONG": "BUY", "SHORT": "SELL"}.get(direction, direction)
            if direction not in ("BUY", "SELL"):
                raise ValueError(f"row {row_num}: invalid direction {direction!r}")
            trade_id = row[id_col].strip()
            if not trade_id:
                raise ValueError(f"row {row_num}: empty trade ID")
            r_value = float(row[r_col].strip().upper().removesuffix("R"))
            if not (-1e6 < r_value < 1e6):
                raise ValueError(f"row {row_num}: invalid R value")
            trades.append({
                "trade_id": trade_id,
                "timestamp_ms": utc_ms(row[time_col], f"row {row_num} {time_col}"),
                "direction": direction,
                "r_multiple": r_value,
            })
    if not trades:
        raise ValueError("baseline CSV is empty")
    if len({t["trade_id"] for t in trades}) != len(trades):
        raise ValueError("trade IDs must be unique")
    return sorted(trades, key=lambda t: (t["timestamp_ms"], t["trade_id"]))


async def replay_events(db_path: Path, trades: list[dict], source_id: str,
                        instrument: str, timeframe_ms: int,
                        max_age_ms: int) -> tuple[list[DeltaConfluence], int, int]:
    start_ms = min(t["timestamp_ms"] for t in trades) - 20 * timeframe_ms - max_age_ms
    end_ms = max(t["timestamp_ms"] for t in trades)
    store = SourceTickStore(str(db_path))
    await store.connect()
    events: list[DeltaConfluence] = []
    tick_count = 0
    bar_count = 0
    try:
        replay = SourceTickReplay(store)

        async def counted() -> AsyncIterator[SourceTick]:
            nonlocal tick_count
            async for tick in replay.iter_ticks(source_id, instrument, start_ms, end_ms):
                tick_count += 1
                yield tick

        history: deque[DeltaBar] = deque(maxlen=20)
        async for current in aggregate_source_tick_stream(
            counted(), timeframe_ms=timeframe_ms, end_ms=end_ms
        ):
            bar_count += 1
            prior = list(history)
            if len(prior) >= 2:
                event = detect_delta_flip(prior[-2:], current)
                if event:
                    events.append(event)
            if len(prior) >= 10:
                event = detect_delta_surge(prior[-20:], current)
                if event:
                    events.append(event)
            if len(prior) >= 3:
                event = detect_delta_transition(prior[-3:], current)
                if event:
                    events.append(event)
            if len(prior) >= 5:
                event = detect_delta_absorption_candidate(prior[-20:], current)
                if event:
                    events.append(event)
            history.append(current)
    finally:
        await store.close()
    if not tick_count or not bar_count:
        raise RuntimeError(f"Replay empty: ticks={tick_count}, completed_bars={bar_count}")
    return events, tick_count, bar_count


def event_index(events: list[DeltaConfluence]) -> dict[tuple[str, str], list[DeltaConfluence]]:
    index: dict[tuple[str, str], list[DeltaConfluence]] = defaultdict(list)
    for event in events:
        index[(event.name, event.direction)].append(event)
    for rows in index.values():
        rows.sort(key=lambda e: e.timestamp_ms)
    return index


def latest_eligible(rows: list[DeltaConfluence], timestamp_ms: int,
                    max_age_ms: int) -> Optional[DeltaConfluence]:
    # Event lists are small; reverse scan makes the no-lookahead rule explicit.
    for event in reversed(rows):
        age = timestamp_ms - event.timestamp_ms
        if age < 0:
            continue
        if age <= max_age_ms:
            return event
        break
    return None


def event_record(event: Optional[DeltaConfluence], trade_ts: int) -> dict:
    if event is None:
        return {}
    return {
        "event_timestamp_ms": event.timestamp_ms,
        "age_ms": trade_ts - event.timestamp_ms,
        "delta": event.delta,
        "delta_pct": event.delta_pct,
        "total_volume": event.total_volume,
        "evidence": event.evidence,
        "source_id": event.source_id,
        "instrument": event.instrument,
    }


def metric_rows(trades: list[dict]) -> dict:
    ordered = sorted(trades, key=lambda t: (t["timestamp_ms"], t["trade_id"]))
    values = [float(t["r_multiple"]) for t in ordered]
    wins = sum(v > 0 for v in values)
    losses = sum(v < 0 for v in values)
    gross_win = sum(v for v in values if v > 0)
    gross_loss = abs(sum(v for v in values if v < 0))
    equity = peak = drawdown = 0.0
    for value in values:
        equity += value
        peak = max(peak, equity)
        drawdown = max(drawdown, peak - equity)
    count = len(values)
    return {
        "trades": count, "wins": wins, "losses": losses,
        "win_rate_pct": wins / count * 100 if count else None,
        "expectancy_r": mean(values) if values else None,
        "profit_factor": gross_win / gross_loss if gross_loss else None,
        "net_r": sum(values), "max_drawdown_r": drawdown,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-csv", required=True, type=Path)
    parser.add_argument("--db-path", required=True, type=Path)
    parser.add_argument("--time-column", default="time_utc")
    parser.add_argument("--direction-column", default="direction")
    parser.add_argument("--r-column", default="R")
    parser.add_argument("--id-column", default="trade_id")
    parser.add_argument("--source-id", default="binance:spot:aggTrades")
    parser.add_argument("--instrument", default="PAXGUSDT")
    parser.add_argument("--timeframe-minutes", type=int, default=5)
    parser.add_argument("--max-age-minutes", type=int, default=5)
    parser.add_argument("--oos-start", required=True)
    parser.add_argument("--output-json", required=True, type=Path)
    parser.add_argument("--output-csv", required=True, type=Path)
    args = parser.parse_args()

    if args.timeframe_minutes < 1 or args.max_age_minutes < 1:
        raise ValueError("timeframe and max age must be positive")
    trades = load_trades(args.baseline_csv, args.time_column,
                         args.direction_column, args.r_column, args.id_column)
    oos_start = utc_ms(args.oos_start, "oos-start")
    max_age_ms = args.max_age_minutes * 60_000
    events, tick_count, bar_count = asyncio.run(replay_events(
        args.db_path, trades, args.source_id, args.instrument,
        args.timeframe_minutes * 60_000, max_age_ms))
    index = event_index(events)

    diagnostic_rows = []
    selected_by_detector = {name: set() for name in DETECTORS}
    for trade in trades:
        row = {
            "trade_id": trade["trade_id"],
            "time_utc_ms": trade["timestamp_ms"],
            "direction": trade["direction"],
            "R": trade["r_multiple"],
            "period": "OOS" if trade["timestamp_ms"] >= oos_start else "development",
        }
        for name in DETECTORS:
            same = latest_eligible(index.get((name, trade["direction"]), []),
                                   trade["timestamp_ms"], max_age_ms)
            opposite_dir = "SELL" if trade["direction"] == "BUY" else "BUY"
            opposite = latest_eligible(index.get((name, opposite_dir), []),
                                       trade["timestamp_ms"], max_age_ms)
            row[f"{name}_matched"] = same is not None
            row[f"{name}_same_direction"] = event_record(same, trade["timestamp_ms"])
            row[f"{name}_opposite_direction"] = event_record(opposite, trade["timestamp_ms"])
            if same is not None:
                selected_by_detector[name].add(trade["trade_id"])
        diagnostic_rows.append(row)

    baseline_full = metric_rows(trades)
    periods = {
        "full": trades,
        "development": [t for t in trades if t["timestamp_ms"] < oos_start],
        "out_of_sample": [t for t in trades if t["timestamp_ms"] >= oos_start],
    }
    overlay_results = {}
    names = list(DETECTORS)
    for size in range(1, len(names) + 1):
        for group in combinations(names, size):
            key = " + ".join(group)
            selected_ids = set.intersection(*(selected_by_detector[n] for n in group))
            overlay_results[key] = {}
            for period, period_trades in periods.items():
                selected = [t for t in period_trades if t["trade_id"] in selected_ids]
                base_metrics = metric_rows(period_trades)
                overlay_metrics = metric_rows(selected)
                overlay_results[key][period] = {
                    **overlay_metrics,
                    "retention_pct": (
                        overlay_metrics["trades"] / base_metrics["trades"] * 100
                        if base_metrics["trades"] else None),
                    "expectancy_lift_r": (
                        overlay_metrics["expectancy_r"] - base_metrics["expectancy_r"]
                        if overlay_metrics["expectancy_r"] is not None
                        and base_metrics["expectancy_r"] is not None else None),
                    "net_r_difference": overlay_metrics["net_r"] - base_metrics["net_r"],
                    "selected_trade_ids": [t["trade_id"] for t in selected],
                }

    event_counts = Counter(e.name for e in events)
    result = {
        "study_type": "diagnostic; fixed detector defaults; no parameter tuning",
        "source_id": args.source_id,
        "instrument": args.instrument,
        "warning": (
            "Binance PAXGUSDT Spot is a gold proxy, not JustMarkets XAUUSD.m. "
            "The same 107-trade sample was used in the prior study; OOS here is not "
            "an independent external validation period."
        ),
        "timeframe_ms": args.timeframe_minutes * 60_000,
        "max_age_ms": max_age_ms,
        "oos_start_ms": oos_start,
        "tick_count": tick_count,
        "completed_bar_count": bar_count,
        "event_counts": {name: event_counts.get(name, 0) for name in DETECTORS},
        "baseline": {period: metric_rows(rows) for period, rows in periods.items()},
        "detector_trade_ids": {
            name: sorted(ids, key=lambda tid: next(t["timestamp_ms"] for t in trades if t["trade_id"] == tid))
            for name, ids in selected_by_detector.items()
        },
        "combinations": overlay_results,
        "trades": diagnostic_rows,
    }

    args.output_json.parent.mkdir(parents=True, exist_ok=True)
    args.output_csv.parent.mkdir(parents=True, exist_ok=True)
    args.output_json.write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf-8")
    columns = ["trade_id", "time_utc_ms", "direction", "R", "period"]
    for name in DETECTORS:
        columns += [f"{name}_matched", f"{name}_same_direction", f"{name}_opposite_direction"]
    with args.output_csv.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        for row in diagnostic_rows:
            writer.writerow({k: json.dumps(v, sort_keys=True) if isinstance(v, (dict, list)) else v
                             for k, v in row.items()})

    print(json.dumps({
        "output_json": str(args.output_json),
        "output_csv": str(args.output_csv),
        "trades": len(trades),
        "ticks": tick_count,
        "completed_bars": bar_count,
        "event_counts": result["event_counts"],
        "baseline": result["baseline"],
        "detector_trade_counts": {name: len(ids) for name, ids in selected_by_detector.items()},
        "combination_count": len(overlay_results),
    }, indent=2))


if __name__ == "__main__":
    main()
