"""Source-aware storage for classified exchange trade prints.

Kept separate from the legacy ticks table: that table is keyed only by instrument and cannot
safely distinguish PAXGUSDT Spot prints from Hyperliquid xyz:GOLD prints.
"""
from __future__ import annotations

import math
import time
from dataclasses import dataclass
from typing import AsyncIterator, Optional

import aiosqlite
from orderflow_system.data.models import Side, Tick


@dataclass(slots=True)
class SourceTick:
    """Executed trade with venue and classification provenance."""
    source_id: str
    venue: str
    market: str
    instrument: str
    timestamp_ms: int
    price: float
    size: float
    side: Side
    trade_id: str
    classification: str = "exchange_aggressor"
    data_origin: str = "live_stream"
    replay: bool = False

    def to_tick(self, *, replay: Optional[bool] = None) -> Tick:
        return Tick(timestamp_ms=self.timestamp_ms, price=self.price, size=self.size,
                    side=self.side, trade_id=self.trade_id,
                    replay=self.replay if replay is None else bool(replay))


SOURCE_TICKS_SCHEMA = """
CREATE TABLE IF NOT EXISTS source_ticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    venue TEXT NOT NULL,
    market TEXT NOT NULL,
    instrument TEXT NOT NULL,
    timestamp_ms INTEGER NOT NULL,
    price REAL NOT NULL CHECK(price > 0),
    size REAL NOT NULL CHECK(size > 0),
    aggressor_side TEXT NOT NULL CHECK(aggressor_side IN ('buy', 'sell')),
    trade_id TEXT NOT NULL,
    classification TEXT NOT NULL,
    data_origin TEXT NOT NULL,
    recorded_at_ms INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_source_ticks_print
    ON source_ticks(source_id, instrument, trade_id) WHERE trade_id != '';
CREATE INDEX IF NOT EXISTS idx_source_ticks_window
    ON source_ticks(source_id, instrument, timestamp_ms, id);
"""


class SourceTickStore:
    """Read/write access to source-isolated exchange prints in SQLite."""
    def __init__(self, db_path: str):
        self.db_path = str(db_path)
        self._db: Optional[aiosqlite.Connection] = None

    async def connect(self) -> None:
        if self._db is not None:
            return
        self._db = await aiosqlite.connect(self.db_path, timeout=15.0)
        await self._db.execute("PRAGMA busy_timeout=15000")
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.executescript(SOURCE_TICKS_SCHEMA)
        await self._db.commit()

    async def close(self) -> None:
        if self._db is not None:
            await self._db.close()
            self._db = None

    def _connection(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("SourceTickStore is not connected")
        return self._db

    async def insert_batch(self, ticks: list[SourceTick]) -> int:
        if not ticks:
            return 0
        now_ms = int(time.time() * 1000)
        rows = []
        for tick in ticks:
            if not all((tick.source_id, tick.venue, tick.market, tick.instrument)):
                raise ValueError("source, venue, market and instrument are required")
            if tick.side not in (Side.BUY, Side.SELL):
                raise ValueError("aggressor side must be BUY or SELL")
            if not str(tick.trade_id).strip():
                raise ValueError("source ticks require a stable trade ID")
            if tick.replay:
                raise ValueError("replay-derived ticks must not be persisted as source data")
            if int(tick.timestamp_ms) <= 0:
                raise ValueError("source tick timestamp must be a positive epoch-millisecond value")
            if tick.classification != "exchange_aggressor":
                raise ValueError("source ticks must carry verified exchange-aggressor classification")
            if tick.data_origin not in ("historical_archive", "live_stream"):
                raise ValueError("source tick origin must be historical_archive or live_stream")
            if (not math.isfinite(float(tick.price)) or not math.isfinite(float(tick.size))
                    or tick.price <= 0 or tick.size <= 0):
                raise ValueError("source tick price and size must be finite and positive")
            rows.append((tick.source_id, tick.venue, tick.market, tick.instrument,
                         int(tick.timestamp_ms), float(tick.price), float(tick.size),
                         tick.side.value, str(tick.trade_id), tick.classification,
                         tick.data_origin, now_ms))
        db = self._connection()
        before = db.total_changes
        await db.executemany(
            "INSERT OR IGNORE INTO source_ticks "
            "(source_id, venue, market, instrument, timestamp_ms, price, size, aggressor_side, "
            "trade_id, classification, data_origin, recorded_at_ms) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
        await db.commit()
        return db.total_changes - before

    async def count(self, source_id: str, instrument: str, start_ms: int, end_ms: int) -> int:
        cur = await self._connection().execute(
            "SELECT COUNT(*) FROM source_ticks WHERE source_id=? AND instrument=? "
            "AND timestamp_ms>=? AND timestamp_ms<?",
            (source_id, instrument, int(start_ms), int(end_ms)))
        row = await cur.fetchone()
        return int(row[0] or 0)

    async def iter_ticks(self, source_id: str, instrument: str, start_ms: int, end_ms: int,
                         *, batch_size: int = 5000,
                         data_origin: Optional[str] = None) -> AsyncIterator[SourceTick]:
        """Stream one source/instrument window in deterministic order."""
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        sql = ("SELECT source_id, venue, market, instrument, timestamp_ms, price, size, "
               "aggressor_side, trade_id, classification, data_origin FROM source_ticks "
               "WHERE source_id=? AND instrument=? AND timestamp_ms>=? AND timestamp_ms<?")
        params: list[object] = [source_id, instrument, int(start_ms), int(end_ms)]
        if data_origin is not None:
            sql += " AND data_origin=?"
            params.append(data_origin)
        sql += " ORDER BY timestamp_ms, CAST(trade_id AS INTEGER), trade_id"
        cursor = await self._connection().execute(sql, params)
        try:
            while True:
                rows = await cursor.fetchmany(batch_size)
                if not rows:
                    break
                for row in rows:
                    yield SourceTick(source_id=row[0], venue=row[1], market=row[2],
                                     instrument=row[3], timestamp_ms=int(row[4]),
                                     price=float(row[5]), size=float(row[6]), side=Side(row[7]),
                                     trade_id=str(row[8]), classification=row[9], data_origin=row[10])
        finally:
            await cursor.close()
