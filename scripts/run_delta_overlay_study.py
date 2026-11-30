"""Run a no-lookahead delta-filter comparison against an unchanged baseline trade export.

The baseline CSV must contain UTC-aware signal/entry time, direction and realized R multiple.
The script only filters the existing trades; it does not alter entries, exits or risk.
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
from collections import Counter, deque
from datetime import datetime, timezone
from pathlib import Path
from typing import AsyncIterator, Optional

from orderflow_system.analytics.delta_confluences import (
    DeltaBar,
    DeltaConfluence,
    aggregate_source_tick_stream,
    detect_delta_absorption_candidate,
    detect_delta_flip,
    detect_delta_surge,
    detect_delta_transition,
)
from orderflow_system.analytics.delta_study import BaselineTrade, compare_delta_overlays
from orderflow_system.atlas.source_replay import SourceTickReplay
from orderflow_system.data.source_store import SourceTick, SourceTickStore
from orderflow_system.main import db_path_for_this_process


def _utc_ms(value: str, label: str) -> int:
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{label} must be an ISO-8601 timestamp with a UTC offset") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{label} must include Z or an explicit UTC offset")
    return int(parsed.astimezone(timezone.utc).timestamp() * 1000)


def _load_baseline(path: Path, time_column: str, direction_column: str,
                   r_column: str, id_column: Optional[str]) -> list[BaselineTrade]:
    trades: list[BaselineTrade] = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        required = (time_column, direction_column, r_column)
        missing = [column for column in required if column not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"baseline CSV is missing columns: {', '.join(missing)}")
        if id_column and id_column not in (reader.fieldnames or []):
            raise ValueError(f"baseline CSV has no ID column named {id_column!r}")
        for row_number, row in enumerate(reader, start=1):
            direction = row[direction_column].strip().upper()
            direction = {"LONG": "BUY", "SHORT": "SELL"}.get(direction, direction)
            r_text = row[r_column].strip().upper().removesuffix("R")
            trade_id = row[id_column].strip() if id_column else f"trade-{row_number}"
            trades.append(BaselineTrade(
                trade_id=trade_id,
                timestamp_ms=_utc_ms(row[time_column], f"row {row_number} {time_column}"),
                direction=direction,
                r_multiple=float(r_text),
            ))
    if not trades:
        raise ValueError("baseline CSV contains no trades")
    return trades


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-csv", required=True, type=Path)
    parser.add_argument("--db-path", type=Path)
    parser.add_argument("--time-column", default="time_utc",
                        help="UTC-aware signal/entry timestamp column (not exit time)")
    parser.add_argument("--direction-column", default="direction")
    parser.add_argument("--r-column", default="R", help="Realized R-multiple column")
    parser.add_argument("--id-column", help="Optional stable trade ID column")
    parser.add_argument("--source-id", default="binance:spot:aggTrades")
    parser.add_argument("--instrument", default="PAXGUSDT")
    parser.add_argument("--timeframe-minutes", type=int, default=5)
    parser.add_argument("--max-age-minutes", type=int, default=5)
    parser.add_argument("--oos-start", help="Optional UTC ISO timestamp, e.g. 2025-06-01T00:00:00Z")
    parser.add_argument("--output", type=Path, default=Path("backtest/out/delta-overlay-study.json"))
    return parser.parse_args()


async def _run(args: argparse.Namespace, trades: list[BaselineTrade]) -> dict[str, object]:
    timeframe_ms = args.timeframe_minutes * 60_000
    max_age_ms = args.max_age_minutes * 60_000
    if timeframe_ms <= 0 or max_age_ms <= 0:
        raise ValueError("timeframe and max age must be positive")
    start_ms = (
        min(trade.timestamp_ms for trade in trades) - 20 * timeframe_ms - max_age_ms
    )
    end_ms = max(trade.timestamp_ms for trade in trades)
    if end_ms <= start_ms:
        raise ValueError("invalid baseline time range")

    db_path = str(args.db_path or db_path_for_this_process())
    store = SourceTickStore(db_path)
    await store.connect()
    try:
        replay = SourceTickReplay(store)
        tick_count = 0
        first_tick_ms: Optional[int] = None
        last_tick_ms: Optional[int] = None

        async def counted_ticks() -> AsyncIterator[SourceTick]:
            nonlocal tick_count, first_tick_ms, last_tick_ms
            async for tick in replay.iter_ticks(
                args.source_id, args.instrument, start_ms, end_ms
            ):
                tick_count += 1
                first_tick_ms = tick.timestamp_ms if first_tick_ms is None else first_tick_ms
                last_tick_ms = tick.timestamp_ms
                yield tick

        history: deque[DeltaBar] = deque(maxlen=20)
        events: list[DeltaConfluence] = []
        completed_bar_count = 0
        async for current in aggregate_source_tick_stream(
            counted_ticks(), timeframe_ms=timeframe_ms, end_ms=end_ms
        ):
            completed_bar_count += 1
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

        if tick_count == 0:
            raise RuntimeError(
                f"No source ticks found for {args.source_id}/{args.instrument}. "
                "Run the historical source backfill first."
            )
        if completed_bar_count == 0:
            raise RuntimeError(
                "No completed delta bars were produced in the baseline window. "
                "Check source coverage, timeframe and baseline timestamp range."
            )

        oos_start_ms = _utc_ms(args.oos_start, "oos-start") if args.oos_start else None
        result = compare_delta_overlays(
            trades, events,
            expected_source_id=args.source_id,
            expected_instrument=args.instrument,
            max_age_ms=max_age_ms,
            oos_start_ms=oos_start_ms,
            overlay_names=(
                "delta_flip", "delta_surge", "delta_transition",
                "delta_absorption_candidate",
            ),
        )
        result["source_tick_count"] = tick_count
        result["source_first_tick_ms"] = first_tick_ms
        result["source_last_tick_ms"] = last_tick_ms
        result["completed_delta_bars"] = completed_bar_count
        event_counts = Counter(event.name for event in events)
        result["confluence_event_counts"] = {
            name: event_counts.get(name, 0) for name in (
                "delta_flip", "delta_surge", "delta_transition",
                "delta_absorption_candidate",
            )
        }
        result["timeframe_ms"] = timeframe_ms
        result["baseline_trade_count"] = len(trades)
        return result
    finally:
        await store.close()


def main() -> None:
    args = _parse_args()
    if not args.baseline_csv.is_file():
        raise FileNotFoundError(args.baseline_csv)
    trades = _load_baseline(
        args.baseline_csv, args.time_column, args.direction_column,
        args.r_column, args.id_column,
    )
    result = asyncio.run(_run(args, trades))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf-8")
    print(json.dumps({
        "output": str(args.output),
        "source_tick_count": result["source_tick_count"],
        "completed_delta_bars": result["completed_delta_bars"],
        "baseline_trade_count": result["baseline_trade_count"],
        "confluence_event_counts": result["confluence_event_counts"],
        "baseline": result["baseline"],
        "overlays": {
            name: item["out_of_sample"] if "out_of_sample" in item else item["full"]
            for name, item in result["overlays"].items()
        },
    }, indent=2))


if __name__ == "__main__":
    main()
