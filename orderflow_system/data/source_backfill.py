"""Source-isolated Binance Spot aggTrade history ingestion.

Reuses the verified Binance archive parser, but writes to source_ticks rather than the legacy
instrument-only ticks table. A UTC day is replaced in one SQLite transaction.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import math
import time
from pathlib import Path
from typing import Any, Callable, Optional

import aiosqlite
from orderflow_system.data import backfill as archive
from orderflow_system.data.models import Side
from orderflow_system.data.source_store import SOURCE_TICKS_SCHEMA

BINANCE_SPOT_SOURCE = "binance:spot:aggTrades"
BINANCE_SPOT_VENUE = "binance"
BINANCE_SPOT_MARKET = "spot"
DEFAULT_INSTRUMENT = "PAXGUSDT"


async def backfill_binance_spot_day(
    db_path: str,
    day: str | dt.date,
    *,
    symbol: str = DEFAULT_INSTRUMENT,
    cache_dir: Optional[Path] = None,
    batch_size: int = archive.BATCH_ROWS,
    opener: Callable[..., Any] = archive.urllib.request.urlopen,
    progress: Optional[Callable[..., None]] = None,
) -> dict[str, Any]:
    """Download and atomically replace one UTC day of Binance Spot aggTrades.

    is_buyer_maker=false is BUY aggressor; true is SELL aggressor, as classified by the shared
    archive parser. Only exchange-classified prints are stored in this source.
    """
    parsed_day = archive.parse_day(day)
    instrument = str(symbol).strip().upper()
    if not instrument or not instrument.isalnum():
        raise ValueError("symbol must be an alphanumeric Binance instrument")
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    start_ms, end_ms = archive.day_window_ms(parsed_day)
    cache = Path(cache_dir) if cache_dir is not None else Path(".")

    def note(stage: str, **fields: Any) -> None:
        if progress is not None:
            try:
                progress(stage, source=BINANCE_SPOT_SOURCE, instrument=instrument,
                         day=parsed_day.isoformat(), **fields)
            except Exception:
                pass

    note("download")
    zip_path, cached = await asyncio.to_thread(
        archive.download_day, instrument, parsed_day, cache,
        market=BINANCE_SPOT_MARKET, opener=opener)
    written = 0
    total_size = 0.0
    first_ts: Optional[int] = None
    last_ts: Optional[int] = None
    now_ms = int(time.time() * 1000)

    async with aiosqlite.connect(str(db_path), timeout=30.0) as db:
        await db.execute("PRAGMA busy_timeout=30000")
        await db.execute("PRAGMA journal_mode=WAL")
        await db.executescript(SOURCE_TICKS_SCHEMA)
        await db.commit()
        await db.execute("BEGIN IMMEDIATE")
        try:
            deleted_cur = await db.execute(
                "DELETE FROM source_ticks WHERE source_id=? AND instrument=? "
                "AND timestamp_ms>=? AND timestamp_ms<?",
                (BINANCE_SPOT_SOURCE, instrument, start_ms, end_ms))
            deleted = deleted_cur.rowcount or 0
            batch: list[tuple[Any, ...]] = []
            async for chunk in archive._stream_batches(
                zip_path, start_ms, end_ms, batch_size, market=BINANCE_SPOT_MARKET, strict=True):
                for tick in chunk:
                    if not (math.isfinite(tick.price) and math.isfinite(tick.size)
                            and tick.price > 0 and tick.size > 0 and tick.trade_id):
                        continue
                    if tick.side not in (Side.BUY, Side.SELL):
                        continue
                    batch.append((BINANCE_SPOT_SOURCE, BINANCE_SPOT_VENUE, BINANCE_SPOT_MARKET,
                                  instrument, int(tick.timestamp_ms), float(tick.price),
                                  float(tick.size), tick.side.value, str(tick.trade_id),
                                  "exchange_aggressor", "historical_archive", now_ms))
                    written += 1
                    total_size += tick.size
                    first_ts = tick.timestamp_ms if first_ts is None else min(first_ts, tick.timestamp_ms)
                    last_ts = tick.timestamp_ms if last_ts is None else max(last_ts, tick.timestamp_ms)
                if batch:
                    await db.executemany(
                        "INSERT INTO source_ticks "
                        "(source_id, venue, market, instrument, timestamp_ms, price, size, "
                        "aggressor_side, trade_id, classification, data_origin, recorded_at_ms) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", batch)
                    batch.clear()
                note("write", ticks=written)
            await db.commit()
        except BaseException:
            await db.rollback()
            raise

    note("done", ticks=written, deleted=deleted)
    return {"source_id": BINANCE_SPOT_SOURCE, "venue": BINANCE_SPOT_VENUE,
            "market": BINANCE_SPOT_MARKET, "instrument": instrument,
            "day": parsed_day.isoformat(), "ticks": written, "deleted": deleted,
            "volume": round(total_size, 8), "first_ts": first_ts, "last_ts": last_ts,
            "cached": cached, "bytes": zip_path.stat().st_size}
