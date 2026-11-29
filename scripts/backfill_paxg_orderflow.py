"""Backfill Binance Spot PAXGUSDT aggTrades into ModFlow's source_ticks table.

Example:
    python scripts/backfill_paxg_orderflow.py --start 2023-01-03 --end 2026-11-26
"""
from __future__ import annotations

import argparse
import asyncio
import datetime as dt
from pathlib import Path

from orderflow_system.data.source_backfill import backfill_binance_spot_day
from orderflow_system.desktop import config_store
from orderflow_system.main import db_path_for_this_process


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", type=dt.date.fromisoformat, default=dt.date(2023, 1, 2))
    parser.add_argument("--end", type=dt.date.fromisoformat, default=dt.date(2026, 11, 27))
    parser.add_argument("--symbol", default="PAXGUSDT")
    parser.add_argument("--db-path", type=Path, default=None)
    parser.add_argument("--cache-dir", type=Path, default=None)
    args = parser.parse_args()
    if args.end < args.start:
        parser.error("--end must be on or after --start")
    return args


async def run(args: argparse.Namespace) -> int:
    db_path = str(args.db_path or db_path_for_this_process())
    cache_dir = args.cache_dir or (config_store.config_dir() / "binance_spot_archive")
    cache_dir.mkdir(parents=True, exist_ok=True)
    day = args.start
    total_ticks = 0
    days_done = 0
    print(f"Source: binance:spot:aggTrades | Instrument: {args.symbol.upper()}")
    print(f"Database: {db_path}")
    print(f"UTC archive range: {args.start.isoformat()} through {args.end.isoformat()}")
    print(f"Archive cache: {cache_dir}")

    while day <= args.end:
        result = await backfill_binance_spot_day(
            db_path, day, symbol=args.symbol, cache_dir=cache_dir)
        days_done += 1
        total_ticks += int(result["ticks"])
        print(f"{day.isoformat()} | {result['ticks']:,} prints | "
              f"{result['volume']:.4f} PAXG | "
              f"{'cached' if result['cached'] else 'downloaded'}")
        day += dt.timedelta(days=1)

    print(f"Complete: {days_done:,} UTC days, {total_ticks:,} classified trades stored.")
    print("This is a PAXG Spot order-flow proxy, not XAUUSD.m execution history.")
    return total_ticks


def main() -> None:
    args = parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
