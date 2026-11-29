"""Tests for source-isolated trade storage and atomic Binance Spot backfill."""
from __future__ import annotations

import asyncio
import datetime as dt
import io
import zipfile
from pathlib import Path

import pytest

from orderflow_system.atlas.source_replay import SourceTickReplay
from orderflow_system.data import source_backfill as sb
from orderflow_system.data.models import Side
from orderflow_system.data.source_store import SourceTick, SourceTickStore

DAY = dt.date(2026, 9, 13)
START_MS, END_MS = 1_789_257_600_000, 1_789_344_000_000


def _archive(rows: list[tuple[str, str, str, int, bool]]) -> bytes:
    payload = ["agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker"]
    for trade_id, price, size, ts, buyer_maker in rows:
        flag = "true" if buyer_maker else "false"
        payload.append(f"{trade_id},{price},{size},{trade_id},{trade_id},{ts},{flag}")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("PAXGUSDT-aggTrades-2026-09-13.csv", "\n".join(payload) + "\n")
    return buf.getvalue()


class _Response:
    def __init__(self, data: bytes):
        self.data = data

    def read(self, n: int = -1) -> bytes:
        chunk, self.data = self.data[:n], self.data[n:]
        return chunk

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


def _opener(data: bytes):
    return lambda _url, timeout=None: _Response(data)


def test_source_store_keeps_venues_and_origins_separate(tmp_path: Path):
    async def run():
        store = SourceTickStore(str(tmp_path / "ticks.db"))
        await store.connect()
        try:
            await store.insert_batch([
                SourceTick("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                           START_MS + 1, 2000.0, 0.4, Side.BUY, "1",
                           data_origin="historical_archive"),
                SourceTick("hyperliquid:xyz:GOLD", "hyperliquid", "hip3", "XAUUSDT",
                           START_MS + 1, 2001.0, 0.2, Side.SELL, "1",
                           data_origin="live_stream")])
            assert await store.count("binance:spot:aggTrades", "PAXGUSDT", START_MS, END_MS) == 1
            assert await store.count("hyperliquid:xyz:GOLD", "XAUUSDT", START_MS, END_MS) == 1
            rows = [r async for r in store.iter_ticks(
                "binance:spot:aggTrades", "PAXGUSDT", START_MS, END_MS)]
            assert len(rows) == 1 and rows[0].side is Side.BUY
            assert rows[0].classification == "exchange_aggressor"
            assert rows[0].data_origin == "historical_archive"
        finally:
            await store.close()
    asyncio.run(run())


def test_binance_spot_backfill_replaces_only_its_source_day(tmp_path: Path):
    data = _archive([
        ("101", "2000.1", "0.25", START_MS + 100, False),
        ("102", "2000.2", "0.50", START_MS + 200, True)])
    db_path = str(tmp_path / "ticks.db")

    async def run():
        store = SourceTickStore(db_path)
        await store.connect()
        await store.insert_batch([
            SourceTick(sb.BINANCE_SPOT_SOURCE, "binance", "spot", "PAXGUSDT",
                       START_MS + 150, 1999.0, 0.1, Side.BUY, "stale",
                       data_origin="historical_archive"),
            SourceTick("hyperliquid:xyz:GOLD", "hyperliquid", "hip3", "XAUUSDT",
                       START_MS + 150, 2001.0, 0.2, Side.SELL, "same-id",
                       data_origin="live_stream")])
        await store.close()
        first = await sb.backfill_binance_spot_day(
            db_path, DAY, cache_dir=tmp_path, opener=_opener(data), batch_size=1)
        second = await sb.backfill_binance_spot_day(
            db_path, DAY, cache_dir=tmp_path, opener=_opener(data), batch_size=1)
        store = SourceTickStore(db_path)
        await store.connect()
        try:
            rows = [r async for r in store.iter_ticks(
                sb.BINANCE_SPOT_SOURCE, "PAXGUSDT", START_MS, END_MS)]
            other = await store.count("hyperliquid:xyz:GOLD", "XAUUSDT", START_MS, END_MS)
            assert first["ticks"] == 2 and first["deleted"] == 1
            assert second["ticks"] == 2 and second["deleted"] == 2
            assert [r.trade_id for r in rows] == ["101", "102"]
            assert [r.side for r in rows] == [Side.BUY, Side.SELL]
            assert all(r.data_origin == "historical_archive" for r in rows)
            assert other == 1, "Binance backfill must never delete Hyperliquid rows"
        finally:
            await store.close()
    asyncio.run(run())


def test_failed_binance_day_rolls_back_the_window_replacement(tmp_path: Path, monkeypatch):
    data = _archive([("201", "2000", "0.2", START_MS + 100, False)])
    db_path = str(tmp_path / "ticks.db")

    async def broken_stream(*_args, **_kwargs):
        yield [type("T", (), {"timestamp_ms": START_MS + 100, "price": 2000.0,
                              "size": 0.2, "trade_id": "201", "side": Side.BUY})()]
        raise RuntimeError("simulated archive parse failure")

    async def run():
        store = SourceTickStore(db_path)
        await store.connect()
        await store.insert_batch([
            SourceTick(sb.BINANCE_SPOT_SOURCE, "binance", "spot", "PAXGUSDT",
                       START_MS + 50, 1998.0, 0.1, Side.SELL, "previous",
                       data_origin="historical_archive")])
        await store.close()
        monkeypatch.setattr(sb.archive, "_stream_batches", broken_stream)
        with pytest.raises(RuntimeError, match="simulated"):
            await sb.backfill_binance_spot_day(
                db_path, DAY, cache_dir=tmp_path, opener=_opener(data), batch_size=1)
        store = SourceTickStore(db_path)
        await store.connect()
        try:
            rows = [r async for r in store.iter_ticks(
                sb.BINANCE_SPOT_SOURCE, "PAXGUSDT", START_MS, END_MS)]
            assert [r.trade_id for r in rows] == ["previous"]
        finally:
            await store.close()
    asyncio.run(run())


def test_source_store_rejects_replay_rows_and_invalid_timestamps(tmp_path: Path):
    async def run():
        store = SourceTickStore(str(tmp_path / "ticks.db"))
        await store.connect()
        try:
            replay = SourceTick("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                                START_MS, 2000.0, 1.0, Side.BUY, "replay-1", replay=True)
            with pytest.raises(ValueError, match="replay-derived"):
                await store.insert_batch([replay])
            invalid_time = SourceTick("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                                      0, 2000.0, 1.0, Side.BUY, "bad-time")
            with pytest.raises(ValueError, match="timestamp"):
                await store.insert_batch([invalid_time])
            assert await store.count("binance:spot:aggTrades", "PAXGUSDT",
                                     START_MS, END_MS) == 0
        finally:
            await store.close()
    asyncio.run(run())


def test_same_millisecond_numeric_trade_ids_replay_in_venue_order(tmp_path: Path):
    async def run():
        store = SourceTickStore(str(tmp_path / "ticks.db"))
        await store.connect()
        try:
            await store.insert_batch([
                SourceTick("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                           START_MS + 10, 2000.2, 0.2, Side.SELL, "10",
                           data_origin="historical_archive"),
                SourceTick("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                           START_MS + 10, 2000.1, 0.1, Side.BUY, "2",
                           data_origin="historical_archive"),
            ])
            replay = SourceTickReplay(store, batch_size=1)
            rows = [tick async for tick in replay.iter_ticks(
                "binance:spot:aggTrades", "PAXGUSDT", START_MS, END_MS)]
            assert [tick.trade_id for tick in rows] == ["2", "10"]
        finally:
            await store.close()
    asyncio.run(run())


def test_source_replay_is_streamed_and_cannot_mix_venues(tmp_path: Path):
    async def run():
        store = SourceTickStore(str(tmp_path / "ticks.db"))
        await store.connect()
        await store.insert_batch([
            SourceTick("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                       START_MS + 20, 2000.2, 0.2, Side.SELL, "2",
                       data_origin="historical_archive"),
            SourceTick("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                       START_MS + 10, 2000.1, 0.1, Side.BUY, "1",
                       data_origin="historical_archive"),
            SourceTick("hyperliquid:xyz:GOLD", "hyperliquid", "hip3", "XAUUSDT",
                       START_MS + 15, 2001.0, 0.3, Side.BUY, "1")])
        try:
            replay = SourceTickReplay(store, batch_size=1)
            seen = []
            count = await replay.run(
                "binance:spot:aggTrades", "PAXGUSDT", START_MS, END_MS,
                lambda tick: seen.append(tick))
            assert count == 2
            assert [tick.trade_id for tick in seen] == ["1", "2"]
            assert all(tick.replay and tick.venue == "binance" for tick in seen)
            assert all(tick.instrument == "PAXGUSDT" for tick in seen)
        finally:
            await store.close()
    asyncio.run(run())


def test_source_tick_requires_stable_identity(tmp_path: Path):
    async def run():
        store = SourceTickStore(str(tmp_path / "ticks.db"))
        await store.connect()
        try:
            bad = SourceTick("s", "v", "m", "i", START_MS, 1.0, 1.0, Side.BUY, "")
            with pytest.raises(ValueError, match="stable trade ID"):
                await store.insert_batch([bad])
        finally:
            await store.close()
    asyncio.run(run())


def test_strict_archive_parser_rejects_malformed_rows_instead_of_committing_partial_history(tmp_path: Path):
    malformed = _archive([("bad-id", "2000", "0.2", START_MS + 100, False)])
    zip_path = sb.archive.cache_path("PAXGUSDT", DAY, tmp_path, market="spot")
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    zip_path.write_bytes(malformed)

    async def run():
        with pytest.raises(ValueError, match="numeric field"):
            async for _chunk in sb.archive._stream_batches(
                zip_path, START_MS, END_MS, 10, market="spot", strict=True):
                pass
    asyncio.run(run())
