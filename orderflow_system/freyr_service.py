"""Freyr's hosted ModFlow engine API.

This service runs the existing ModFlow pipeline as the sole trading-intelligence
process. It deliberately exposes read-only, authenticated signal delivery; it
does not accept Freyr-generated candidates or allow Freyr to make trade decisions.
"""
from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import hmac
import json
import logging
import math
import os
import sqlite3
import threading
import time
import urllib.parse
import urllib.request
from contextlib import asynccontextmanager
from enum import Enum
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, Response

from orderflow_system.config import settings as runtime_settings
from orderflow_system.config.settings import DataSource, get_gold_config
from orderflow_system.data.binance_feed import BinanceFeed
from orderflow_system.data.models import Candle
from orderflow_system.main import OrderflowSystem

SIGNATURE_WINDOW_SECONDS = 60
MAX_SIGNAL_ROWS = 100
ANALYSIS_CANDLE_HISTORY = 52_000  # 33 completed daily bars plus buffer, sourced from verified closed M1 history.

logger = logging.getLogger(__name__)

ANALYSIS_MIN_HISTORY = 47_520  # 33 x 1,440 closed M1 candles; never lower the daily-history requirement.
ANALYSIS_INTERVAL_MS = 60_000
NEWS_ANALYSIS_CANDLE_LIMIT = 1_800
BINANCE_KLINES_URL = "https://fapi.binance.com/fapi/v1/klines"
HYPERLIQUID_INFO_URL = "https://api.hyperliquid.xyz/info"
ANALYSIS_HISTORY_LOCK = asyncio.Lock()


def _news_analysis_candle_window(candles: list[Candle], limit: int = NEWS_ANALYSIS_CANDLE_LIMIT) -> list[Candle]:
    """Return a bounded, ordered window of completed M1 bars for pre-news analysis."""
    safe_limit = max(120, min(int(limit), NEWS_ANALYSIS_CANDLE_LIMIT))
    ordered = sorted(
        (c for c in candles if isinstance(c.timestamp_ms, int) and c.timestamp_ms >= 0
         and all(math.isfinite(v) for v in (c.open, c.high, c.low, c.close, c.volume))
         and c.open > 0 and c.high >= max(c.open, c.close, c.low)
         and c.low <= min(c.open, c.close, c.high) and c.volume >= 0),
        key=lambda c: c.timestamp_ms,
    )
    deduped = {c.timestamp_ms: c for c in ordered}
    return list(deduped.values())[-safe_limit:]


def _parse_binance_analysis_klines(rows: list) -> list[Candle]:
    candles: list[Candle] = []
    for row in rows:
        if not isinstance(row, list) or len(row) < 11:
            continue
        try:
            timestamp = int(row[0])
            opened, high, low, close = map(float, row[1:5])
            volume = float(row[5])
            buy_volume = float(row[9])
            if timestamp < 0 or not all(math.isfinite(v) for v in (opened, high, low, close, volume, buy_volume)):
                continue
            if min(opened, high, low, close) <= 0 or volume < 0 or buy_volume < 0 or buy_volume > volume:
                continue
            candles.append(Candle(timestamp_ms=timestamp, open=opened, high=high, low=low, close=close,
                                  volume=volume, buy_volume=buy_volume, sell_volume=max(0.0, volume - buy_volume)))
        except (TypeError, ValueError, OverflowError):
            continue
    return candles


def _parse_hyperliquid_analysis_candles(rows: list) -> list[Candle]:
    candles: list[Candle] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        try:
            timestamp = int(row["t"])
            opened, high, low, close, volume = (float(row[k]) for k in ("o", "h", "l", "c", "v"))
            if timestamp < 0 or not all(math.isfinite(v) for v in (opened, high, low, close, volume)):
                continue
            if min(opened, high, low, close) <= 0 or volume < 0:
                continue
            # Hyperliquid candleSnapshot has no taker-side split. Leave it absent so
            # Freyr's internal ModFlow engine explicitly estimates delta from candle data.
            candles.append(Candle(timestamp_ms=timestamp, open=opened, high=high, low=low, close=close,
                                  volume=volume, buy_volume=0.0, sell_volume=0.0))
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    return candles


def _fetch_binance_analysis_history(start_ms: int, end_ms: int) -> list[Candle]:
    candles: list[Candle] = []
    cursor = start_ms
    while cursor < end_ms and len(candles) < ANALYSIS_CANDLE_HISTORY:
        query = urllib.parse.urlencode({"symbol": "XAUUSDT", "interval": "1m", "startTime": cursor,
                                        "endTime": end_ms, "limit": 1500})
        request = urllib.request.Request(f"{BINANCE_KLINES_URL}?{query}",
                                         headers={"User-Agent": "Freyr-ModFlow/1.0"})
        with urllib.request.urlopen(request, timeout=12) as response:
            rows = json.loads(response.read().decode("utf-8"))
        if not isinstance(rows, list) or not rows:
            break
        batch = _parse_binance_analysis_klines(rows)
        candles.extend(c for c in batch if c.timestamp_ms + ANALYSIS_INTERVAL_MS <= end_ms)
        next_cursor = int(rows[-1][0]) + ANALYSIS_INTERVAL_MS
        if next_cursor <= cursor:
            break
        cursor = next_cursor
    return sorted({c.timestamp_ms: c for c in candles}.values(), key=lambda c: c.timestamp_ms)[-ANALYSIS_CANDLE_HISTORY:]


def _fetch_hyperliquid_analysis_history(start_ms: int, end_ms: int) -> list[Candle]:
    """Fetch the full review window in bounded pages; one candleSnapshot call is not enough."""
    candles: list[Candle] = []
    page_ms = 1000 * ANALYSIS_INTERVAL_MS
    cursor = start_ms
    while cursor < end_ms and len(candles) < ANALYSIS_CANDLE_HISTORY:
        page_end = min(cursor + page_ms, end_ms)
        payload = json.dumps({"type": "candleSnapshot", "req": {"coin": "xyz:GOLD", "interval": "1m",
                                                                 "startTime": cursor, "endTime": page_end}}).encode()
        request = urllib.request.Request(HYPERLIQUID_INFO_URL, data=payload,
                                         headers={"Content-Type": "application/json", "User-Agent": "Freyr-ModFlow/1.0"})
        with urllib.request.urlopen(request, timeout=20) as response:
            rows = json.loads(response.read().decode("utf-8"))
        if not isinstance(rows, list):
            raise ValueError("Hyperliquid returned an invalid candle history payload")
        candles.extend(c for c in _parse_hyperliquid_analysis_candles(rows)
                       if cursor <= c.timestamp_ms and c.timestamp_ms + ANALYSIS_INTERVAL_MS <= end_ms)
        cursor = page_end
    return sorted({c.timestamp_ms: c for c in candles}.values(), key=lambda c: c.timestamp_ms)[-ANALYSIS_CANDLE_HISTORY:]


def fetch_analysis_history(source: DataSource, now_ms: int | None = None) -> list[Candle]:
    end_ms = ((int(now_ms or time.time() * 1000) // ANALYSIS_INTERVAL_MS) * ANALYSIS_INTERVAL_MS) - 1
    start_ms = end_ms - ANALYSIS_CANDLE_HISTORY * ANALYSIS_INTERVAL_MS
    if source == DataSource.BINANCE:
        return _fetch_binance_analysis_history(start_ms, end_ms)
    return _fetch_hyperliquid_analysis_history(start_ms, end_ms)


def fetch_verified_analysis_history(preferred_source: DataSource) -> tuple[list[Candle], DataSource, list[str]]:
    """Try the configured source first, then the other verified Gold venue for historical candles."""
    sources = [preferred_source]
    alternate = DataSource.HYPERLIQUID if preferred_source == DataSource.BINANCE else DataSource.BINANCE
    sources.append(alternate)
    failures: list[str] = []
    for source in sources:
        try:
            candles = fetch_analysis_history(source)
            if len(candles) >= ANALYSIS_MIN_HISTORY:
                logger.info(
                    "Verified screenshot history loaded: source=%s candles=%d",
                    source.value, len(candles),
                )
                return candles, source, failures
            failures.append(f"{source.value}: returned {len(candles)} closed 1m candles; need {ANALYSIS_MIN_HISTORY}")
            logger.warning("Insufficient screenshot history from %s: %d/%d candles",
                           source.value, len(candles), ANALYSIS_MIN_HISTORY)
        except Exception as exc:  # noqa: BLE001 — try the other public Gold venue
            failures.append(f"{source.value}: {type(exc).__name__}: {str(exc)[:180]}")
            logger.warning("Screenshot history fetch failed for %s: %s", source.value, exc)
    raise RuntimeError("; ".join(failures) or "No Gold history source returned data")


def choose_gold_data_source(binance_symbols: dict[str, bool]) -> DataSource:
    """Prefer Binance XAUUSDT; use Hyperliquid xyz:GOLD when Binance does not list it."""
    return DataSource.BINANCE if binance_symbols.get("XAUUSDT", False) else DataSource.HYPERLIQUID


async def probe_gold_data_source() -> DataSource:
    try:
        availability = await asyncio.to_thread(BinanceFeed.validate_symbols, ["XAUUSDT"])
    except Exception as exc:  # noqa: BLE001 — unavailable primary feed selects the fallback
        logger.warning("Binance XAUUSDT probe failed; selecting Hyperliquid xyz:GOLD: %s", exc)
        availability = {}
    source = choose_gold_data_source(availability)
    logger.info("Freyr Gold primary/fallback source selected: %s", source.value)
    return source


def _json_value(value: Any) -> Any:
    if isinstance(value, Enum):
        return value.value
    if dataclasses.is_dataclass(value):
        return {key: _json_value(item) for key, item in dataclasses.asdict(value).items()}
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_value(item) for item in value]
    return value


def _verify_request(method: str, path: str, timestamp: str, nonce: str, signature: str) -> bool:
    secret = os.environ.get("FREYR_MODFLOW_SHARED_SECRET", "")
    if len(secret) < 32 or not timestamp or not nonce or not signature:
        return False
    try:
        request_time = int(timestamp)
        # The client sends a canonical UUID nonce; reject malformed values before storage.
        import uuid
        if str(uuid.UUID(nonce)) != nonce.lower():
            return False
    except (TypeError, ValueError, AttributeError):
        return False
    now = int(time.time())
    if abs(now - request_time) > SIGNATURE_WINDOW_SECONDS:
        return False
    canonical = f"{timestamp}\n{nonce}\n{method.upper()}\n{path}\n".encode("utf-8")
    expected = hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)


def _signed_json_response(payload: dict[str, Any], timestamp: str, nonce: str, path: str = "/v1/signals") -> Response:
    """Bind the response body to the authenticated request with a SHA-256 content hash."""
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
    content_hash = hashlib.sha256(body).hexdigest()
    canonical = f"{timestamp}\n{nonce}\nGET\n{path}\n{content_hash}\n".encode("utf-8")
    secret = os.environ["FREYR_MODFLOW_SHARED_SECRET"].encode("utf-8")
    signature = hmac.new(secret, canonical, hashlib.sha256).hexdigest()
    return Response(
        content=body,
        media_type="application/json",
        headers={
            "x-modflow-timestamp": timestamp,
            "x-modflow-nonce": nonce,
            "x-modflow-content-sha256": content_hash,
            "x-modflow-signature": signature,
        },
    )


class FreyrEventStore:
    """Durable outbox for ModFlow decisions and the active gold trade state."""

    def __init__(self, path: str):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self._lock = threading.Lock()
        self.healthy = True
        self._db = sqlite3.connect(path, check_same_thread=False, timeout=10)
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS freyr_events ("
            "event_id TEXT PRIMARY KEY, timestamp_ms INTEGER NOT NULL, payload TEXT NOT NULL, "
            "dispatched_at_ms INTEGER)"
        )
        event_columns = {row[1] for row in self._db.execute("PRAGMA table_info(freyr_events)").fetchall()}
        if "dispatched_at_ms" not in event_columns:
            self._db.execute("ALTER TABLE freyr_events ADD COLUMN dispatched_at_ms INTEGER")
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS freyr_trade_state ("
            "symbol TEXT PRIMARY KEY, payload TEXT NOT NULL, updated_at_ms INTEGER NOT NULL)"
        )
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS freyr_milestones ("
            "entry_time_ms INTEGER PRIMARY KEY, milestone_pips INTEGER NOT NULL)"
        )
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS freyr_nonces ("
            "nonce TEXT PRIMARY KEY, created_at_s INTEGER NOT NULL)"
        )
        self._db.commit()

    def claim_nonce(self, nonce: str, now_seconds: int | None = None) -> bool:
        """Atomically claim a signed request nonce; duplicate requests are rejected."""
        now = int(now_seconds if now_seconds is not None else time.time())
        cutoff = now - (SIGNATURE_WINDOW_SECONDS * 2)
        with self._lock:
            try:
                self._db.execute("BEGIN IMMEDIATE")
                self._db.execute("DELETE FROM freyr_nonces WHERE created_at_s < ?", (cutoff,))
                self._db.execute(
                    "INSERT INTO freyr_nonces(nonce, created_at_s) VALUES (?, ?)",
                    (nonce, now),
                )
                self._db.commit()
                return True
            except sqlite3.IntegrityError:
                self._db.rollback()
                return False
            except Exception:
                self._db.rollback()
                self.healthy = False
                raise

    def append(self, symbol: str, aggregate: Any, trade: Any) -> None:
        payload = _json_value(aggregate)
        payload["symbol"] = symbol
        trade_payload = _json_value(trade) if trade is not None else None
        payload["active_trade"] = trade_payload
        event_key = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        event_id = hashlib.sha256(event_key.encode("utf-8")).hexdigest()
        timestamp_ms = int(payload.get("timestamp_ms") or time.time() * 1000)
        with self._lock:
            self._db.execute(
                "INSERT OR IGNORE INTO freyr_events(event_id, timestamp_ms, payload) VALUES (?, ?, ?)",
                (event_id, timestamp_ms, json.dumps(payload, separators=(",", ":"))),
            )
            phase = str((trade_payload or {}).get("phase", "")).lower()
            if trade_payload is not None and phase not in {"closed", "expired"}:
                self._db.execute(
                    "INSERT INTO freyr_trade_state(symbol, payload, updated_at_ms) VALUES (?, ?, ?) "
                    "ON CONFLICT(symbol) DO UPDATE SET payload=excluded.payload, updated_at_ms=excluded.updated_at_ms",
                    (symbol, json.dumps(trade_payload, separators=(",", ":")), int(time.time() * 1000)),
                )
            else:
                # A price-triggered exit often arrives with trade=None. Remove the
                # persisted active state so a later process restart cannot resurrect it.
                self._db.execute("DELETE FROM freyr_trade_state WHERE symbol = ?", (symbol,))
            self._db.execute("DELETE FROM freyr_events WHERE timestamp_ms < ?", (int(time.time() * 1000) - 30 * 86400_000,))
            self._db.commit()

    async def append_async(self, symbol: str, aggregate: Any, trade: Any) -> None:
        try:
            await asyncio.to_thread(self.append, symbol, aggregate, trade)
            self.healthy = True
        except Exception:
            self.healthy = False
            raise

    def latest_events(self, limit: int = MAX_SIGNAL_ROWS) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT event_id, payload FROM freyr_events ORDER BY timestamp_ms DESC LIMIT ?",
                (max(1, min(limit, MAX_SIGNAL_ROWS)),),
            ).fetchall()
        events = []
        for event_id, raw_payload in reversed(rows):
            payload = json.loads(raw_payload)
            payload["event_id"] = str(event_id)
            events.append(payload)
        return events

    def pending_events(self, limit: int = 1000) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT event_id, payload FROM freyr_events WHERE dispatched_at_ms IS NULL "
                "ORDER BY timestamp_ms ASC, event_id ASC LIMIT ?",
                (max(1, min(limit, 5000)),),
            ).fetchall()
        events = []
        for event_id, raw_payload in rows:
            payload = json.loads(raw_payload)
            payload["event_id"] = str(event_id)
            events.append(payload)
        return events

    def load_trade(self, symbol: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._db.execute(
                "SELECT payload FROM freyr_trade_state WHERE symbol = ?", (symbol,)
            ).fetchone()
        return json.loads(row[0]) if row else None

    def clear_trade_state(self, symbol: str) -> None:
        with self._lock:
            self._db.execute("DELETE FROM freyr_trade_state WHERE symbol = ?", (symbol,))
            self._db.commit()

    def clear_signal_state(self) -> dict[str, int]:
        """Clear persisted signal/outbox state while preserving nonce replay protection."""
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                counts = {
                    "events": self._db.execute("SELECT COUNT(*) FROM freyr_events").fetchone()[0],
                    "trade_states": self._db.execute("SELECT COUNT(*) FROM freyr_trade_state").fetchone()[0],
                    "milestones": self._db.execute("SELECT COUNT(*) FROM freyr_milestones").fetchone()[0],
                }
                self._db.execute("DELETE FROM freyr_events")
                self._db.execute("DELETE FROM freyr_trade_state")
                self._db.execute("DELETE FROM freyr_milestones")
                self._db.commit()
                return counts
            except Exception:
                self._db.rollback()
                self.healthy = False
                raise

    def last_milestone(self, entry_time_ms: int) -> int:
        with self._lock:
            row = self._db.execute(
                "SELECT milestone_pips FROM freyr_milestones WHERE entry_time_ms = ?",
                (entry_time_ms,),
            ).fetchone()
        return int(row[0]) if row else 0

    def append_milestone(self, entry_time_ms: int, milestone_pips: int, symbol: str, event: dict[str, Any], trade: Any) -> bool:
        payload = _json_value(event)
        payload["symbol"] = symbol
        payload["active_trade"] = _json_value(trade) if trade is not None else None
        event_id = hashlib.sha256(
            f"milestone:{entry_time_ms}:{milestone_pips}".encode("utf-8")
        ).hexdigest()
        timestamp_ms = int(payload.get("timestamp_ms") or time.time() * 1000)
        with self._lock:
            try:
                self._db.execute("BEGIN IMMEDIATE")
                row = self._db.execute(
                    "SELECT milestone_pips FROM freyr_milestones WHERE entry_time_ms = ?",
                    (entry_time_ms,),
                ).fetchone()
                last = int(row[0]) if row else 0
                if milestone_pips <= last:
                    self._db.rollback()
                    self.healthy = True
                    return False
                self._db.execute(
                    "INSERT OR IGNORE INTO freyr_events(event_id, timestamp_ms, payload) VALUES (?, ?, ?)",
                    (event_id, timestamp_ms, json.dumps(payload, separators=(",", ":"))),
                )
                self._db.execute(
                    "INSERT INTO freyr_milestones(entry_time_ms, milestone_pips) VALUES (?, ?) "
                    "ON CONFLICT(entry_time_ms) DO UPDATE SET milestone_pips = MAX(milestone_pips, excluded.milestone_pips)",
                    (entry_time_ms, milestone_pips),
                )
                self._db.commit()
                self.healthy = True
                return True
            except Exception:
                self._db.rollback()
                self.healthy = False
                raise

    async def append_milestone_async(self, entry_time_ms: int, milestone_pips: int, symbol: str, event: dict[str, Any], trade: Any) -> bool:
        return await asyncio.to_thread(self.append_milestone, entry_time_ms, milestone_pips, symbol, event, trade)

    def pending_dispatches(self, limit: int = 100) -> list[str]:
        with self._lock:
            rows = self._db.execute(
                "SELECT event_id FROM freyr_events WHERE dispatched_at_ms IS NULL "
                "ORDER BY timestamp_ms ASC, event_id ASC LIMIT ?",
                (max(1, min(limit, 1000)),),
            ).fetchall()
        return [str(row[0]) for row in rows]

    def mark_dispatched(self, event_ids: list[str]) -> None:
        if not event_ids:
            return
        with self._lock:
            try:
                self._db.execute("BEGIN IMMEDIATE")
                for start in range(0, len(event_ids), 500):
                    batch = event_ids[start:start + 500]
                    placeholders = ",".join("?" for _ in batch)
                    self._db.execute(
                        f"UPDATE freyr_events SET dispatched_at_ms = ? WHERE event_id IN ({placeholders})",
                        (int(time.time() * 1000), *batch),
                    )
                self._db.commit()
                self.healthy = True
            except Exception:
                self._db.rollback()
                self.healthy = False
                raise

    def close(self) -> None:
        with self._lock:
            self._db.close()


def _milestone_pips(price: float, entry_price: float, direction: str, pip_size: float = 0.1, step: int = 50) -> int:
    if pip_size <= 0 or step <= 0:
        raise ValueError("pip_size and step must be positive")
    move = (price - entry_price) * (1 if direction.lower() == "buy" else -1)
    return int(max(0.0, move / pip_size) // step) * step


def _restore_trade(raw: dict[str, Any]):
    from orderflow_system.data.models import Signal, SignalType, Side, TradePhase, TradeState

    def restore_signal(item: dict[str, Any]) -> Signal:
        return Signal(
            timestamp_ms=int(item["timestamp_ms"]),
            signal_type=SignalType(item["signal_type"]),
            direction=Side(item["direction"]),
            price_level=float(item["price_level"]),
            strength=float(item.get("strength") or 0),
            details=dict(item.get("details") or {}),
        )

    return TradeState(
        instrument=str(raw["instrument"]),
        direction=Side(raw["direction"]),
        phase=TradePhase(raw["phase"]),
        qualified_level=float(raw.get("qualified_level") or 0),
        entry_price=float(raw.get("entry_price") or 0),
        stop_loss=float(raw.get("stop_loss") or 0),
        take_profit=float(raw.get("take_profit") or 0),
        break_even_price=float(raw.get("break_even_price") or 0),
        trail_stop=float(raw.get("trail_stop") or 0),
        absorption_signals=[restore_signal(item) for item in raw.get("absorption_signals", [])],
        initiative_signals=[restore_signal(item) for item in raw.get("initiative_signals", [])],
        entry_time_ms=int(raw.get("entry_time_ms") or 0),
        rr_ratio=float(raw.get("rr_ratio") or 0),
        pnl_ticks=float(raw.get("pnl_ticks") or 0),
        notes=str(raw.get("notes") or ""),
    )


def build_gold_engine(source: DataSource, store: FreyrEventStore) -> OrderflowSystem:
    engine = OrderflowSystem(instruments=[get_gold_config()], data_source=source)
    # Retain enough M1 history for 33 daily bars and the hosted 1D/4H/1H/15M alignment checks.
    pipeline = engine.pipelines.get("XAUUSDT")
    if pipeline is not None:
        pipeline.candle_builder._max_history = max(pipeline.candle_builder._max_history, ANALYSIS_CANDLE_HISTORY)
    engine.aggregator.min_composite_score = 50.0
    engine.aggregator.signal_cooldown_seconds = 600.0
    # Gold entries must offer at least 1.8R to the next valid structural target.
    engine.aggregator.min_rr_ratio = 1.8
    saved_trade = store.load_trade("XAUUSDT")
    if saved_trade and str(saved_trade.get("phase", "")).lower() in {
        "watching", "position_open", "break_even", "trailing"
    }:
        engine.aggregator._active_trades["XAUUSDT"] = _restore_trade(saved_trade)
    elif saved_trade:
        # Never restore a terminal trade as the current active setup.
        store.clear_trade_state("XAUUSDT")
    previous_events = store.latest_events(1)
    if previous_events:
        engine.aggregator._last_signal_time["XAUUSDT"] = int(previous_events[-1].get("timestamp_ms") or 0)

    async def persist_aggregate(symbol: str, aggregate: Any, trade: Any) -> None:
        await store.append_async(symbol, aggregate, trade)

    engine._on_aggregated_signal = persist_aggregate
    return engine

def _market_data_status(engine: OrderflowSystem | None, now_ms: int | None = None) -> dict[str, Any]:
    """Measure live trade freshness separately from candle-close and order-book freshness."""
    now = int(now_ms if now_ms is not None else time.time() * 1000)
    if engine is None:
        return {
            "trade_fresh": False, "tick_age_ms": None, "last_tick_at": None,
            "candle_age_ms": None, "last_candle_at": None,
            "orderbook_fresh": False, "orderbook_age_ms": None,
        }
    pipeline = engine.pipelines.get("XAUUSDT")
    if pipeline is None:
        return {
            "trade_fresh": False, "tick_age_ms": None, "last_tick_at": None,
            "candle_age_ms": None, "last_candle_at": None,
            "orderbook_fresh": False, "orderbook_age_ms": None,
        }

    tick_at = int(getattr(pipeline, "_last_tick_timestamp_ms", 0) or 0)
    tick_age = now - tick_at if tick_at else None
    trade_fresh = bool(
        pipeline._tick_count > 0 and tick_age is not None and 0 <= tick_age <= 180_000
    )

    candle = engine._last_candles.get("XAUUSDT")
    candle_at = int(candle.timestamp_ms) if candle is not None else 0
    candle_age = now - candle_at if candle_at else None

    tracker = getattr(pipeline, "orderbook_tracker", None)
    book = getattr(tracker, "latest_snapshot", None)
    book_at = int(getattr(book, "timestamp_ms", 0) or 0) if book is not None else 0
    book_age = now - book_at if book_at else None
    orderbook_fresh = bool(
        book is not None and not getattr(book, "stale", True)
        and book_age is not None and 0 <= book_age <= 60_000
    )
    return {
        "trade_fresh": trade_fresh,
        "tick_age_ms": tick_age,
        "last_tick_at": tick_at or None,
        "candle_age_ms": candle_age,
        "last_candle_at": candle_at or None,
        "orderbook_fresh": orderbook_fresh,
        "orderbook_age_ms": book_age,
    }


def _operating_mode(source: DataSource, market: dict[str, Any]) -> str:
    """NORMAL requires primary Binance trades and a fresh L2 book; otherwise operate degraded."""
    return (
        "normal"
        if source == DataSource.BINANCE and market.get("trade_fresh") and market.get("orderbook_fresh")
        else "degraded"
    )


async def _switch_gold_engine(app: FastAPI, store: FreyrEventStore, source: DataSource, reason: str) -> None:
    """Replace the single active Gold engine without running two writers against the same stores."""
    old_engine: OrderflowSystem = app.state.engine
    old_task: asyncio.Task = app.state.engine_task
    try:
        await old_engine.stop()
    except Exception:
        logger.exception("Failed to stop the previous ModFlow engine during source switch")
    if not old_task.done():
        old_task.cancel()
    await asyncio.gather(old_task, return_exceptions=True)

    replacement = build_gold_engine(source, store)
    app.state.engine = replacement
    app.state.data_source = source
    app.state.market_source = (
        "Binance USDⓈ-M XAUUSDT" if source == DataSource.BINANCE else "Hyperliquid xyz:GOLD"
    )
    app.state.degraded_reason = "" if source == DataSource.BINANCE else reason
    app.state.engine_task = asyncio.create_task(
        replacement.start(),
        name="modflow-gold-binance-primary" if source == DataSource.BINANCE else "modflow-gold-hyperliquid-fallback",
    )
    logger.warning(
        "Freyr operating mode switched: mode=%s source=%s reason=%s",
        "normal" if source == DataSource.BINANCE else "degraded",
        source.value,
        reason,
    )



async def monitor_trade_milestones(app: FastAPI, store: FreyrEventStore) -> None:
    """Emit durable +50-pip gold milestones from ModFlow's live trade state."""
    pip_size = 0.1
    milestone_step = 50
    while True:
        try:
            engine: OrderflowSystem = app.state.engine
            pipeline = engine.pipelines.get("XAUUSDT")
            trade = engine.aggregator.get_active_trade("XAUUSDT")
            if pipeline is not None and trade is not None and engine._running:
                phase = str(getattr(trade.phase, "value", trade.phase))
                latest = engine._last_candles.get("XAUUSDT")
                candle_age = int(time.time() * 1000) - int(latest.timestamp_ms) if latest else None
                price = float(pipeline._current_price or 0)
                if (
                    phase in {"position_open", "break_even", "trailing"}
                    and trade.entry_time_ms > 0
                    and price > 0
                    and candle_age is not None
                    and 0 <= candle_age <= 180_000
                ):
                    direction = str(getattr(trade.direction, "value", trade.direction)).lower()
                    reached = _milestone_pips(price, float(trade.entry_price), direction, pip_size, milestone_step)
                    last = await asyncio.to_thread(store.last_milestone, int(trade.entry_time_ms))
                    for milestone in range(last + milestone_step, reached + 1, milestone_step):
                        now_ms = int(time.time() * 1000)
                        event = {
                            "timestamp_ms": now_ms,
                            "symbol": "XAUUSDT",
                            "direction": direction,
                            "composite_score": 0.0,
                            "action": "milestone",
                            "entry_price": float(trade.entry_price),
                            "observed_price": price,
                            "suggested_sl": float(trade.stop_loss),
                            "suggested_tp": float(trade.take_profit),
                            "risk_reward": float(trade.rr_ratio),
                            "notes": f"+{milestone} gold pips reached at {price:.2f}. ModFlow continues managing the trade.",
                            "signals": [],
                        }
                        await store.append_milestone_async(int(trade.entry_time_ms), milestone, "XAUUSDT", event, trade)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("ModFlow milestone monitor failed")
            store.healthy = False
        await asyncio.sleep(1.0)


def _trigger_freyr_signal_scan(url: str, secret: str) -> None:
    request = urllib.request.Request(
        url,
        method="GET",
        headers={
            "Authorization": f"Bearer {secret}",
            "Cache-Control": "no-store",
            "User-Agent": "ModFlow-Freyr-Event-Dispatcher/1.0",
        },
    )
    with urllib.request.urlopen(request, timeout=70) as response:
        status = int(response.status)
        body = response.read()
    if status < 200 or status >= 300:
        raise RuntimeError(f"Freyr signal scan returned HTTP {status}")
    result = json.loads(body.decode("utf-8"))
    if not result.get("ok", False):
        raise RuntimeError("Freyr signal scan did not confirm successful processing")


def _trigger_freyr_signal_reset(url: str, secret: str) -> dict[str, Any]:
    parsed = urllib.parse.urlsplit(url)
    parent = parsed.path.rsplit("/", 1)[0]
    reset_url = urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parent + "/reset-signals", "", ""))
    request = urllib.request.Request(
        reset_url,
        data=json.dumps({"confirm": "RESET_ALL_SIGNAL_DATA"}).encode("utf-8"),
        method="POST",
        headers={
            "Authorization": f"Bearer {secret}",
            "Content-Type": "application/json",
            "Cache-Control": "no-store",
            "User-Agent": "ModFlow-Freyr-State-Reset/1.0",
        },
    )
    with urllib.request.urlopen(request, timeout=70) as response:
        result = json.loads(response.read().decode("utf-8"))
    if not result.get("ok", False):
        raise RuntimeError("Freyr did not confirm the signal-data reset")
    return result


async def reset_freyr_signal_state_once(url: str, secret: str) -> None:
    """Run the explicitly armed one-time cross-service signal reset."""
    await asyncio.sleep(8.0)  # Allow the Freyr deployment to finish starting.
    retry_delay = 3.0
    while True:
        try:
            result = await asyncio.to_thread(_trigger_freyr_signal_reset, url, secret)
            logger.warning("Freyr/Postgres signal reset confirmed: %s", result.get("reset", {}))
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            target = urllib.parse.urlsplit(url)
            logger.exception(
                "Freyr signal reset not yet confirmed for %s; retrying in %.1f seconds",
                target.netloc, retry_delay,
            )
            await asyncio.sleep(retry_delay)
            retry_delay = min(retry_delay * 2.0, 60.0)


async def dispatch_freyr_events(store: FreyrEventStore) -> None:
    """Push durable events and reconcile trade lifecycle at least once per minute."""
    url = os.environ.get("FREYR_WEBHOOK_URL", "").strip()
    secret = (os.environ.get("FREYR_MODFLOW_SHARED_SECRET", "") or os.environ.get("FREYR_CRON_SECRET", "")).strip()
    if os.environ.get("FREYR_WEBHOOK_ENABLED", "0") != "1" or not url or not secret:
        logger.warning("Freyr event push is disabled or awaiting FREYR_WEBHOOK_URL/FREYR_CRON_SECRET configuration")
        while True:
            await asyncio.sleep(30.0)

    retry_delay = 2.0
    last_successful_sync = 0.0
    sync_interval = 60.0
    while True:
        try:
            pending = await asyncio.to_thread(store.pending_dispatches, 1000)
            elapsed = time.monotonic() - last_successful_sync
            if not pending and elapsed < sync_interval:
                await asyncio.sleep(min(2.0, sync_interval - elapsed))
                continue

            # Do not rely on a new signal event to trigger lifecycle reconciliation.
            # A periodic pull also recovers exits missed during a transient Freyr outage.
            await asyncio.to_thread(_trigger_freyr_signal_scan, url, secret)
            if pending:
                await asyncio.to_thread(store.mark_dispatched, pending)
            last_successful_sync = time.monotonic()
            retry_delay = 2.0
        except asyncio.CancelledError:
            raise
        except Exception:
            target = urllib.parse.urlsplit(url)
            logger.exception(
                "Freyr event push/reconciliation failed for %s%s; retrying in %.1f seconds",
                target.netloc, target.path, retry_delay,
            )
            await asyncio.sleep(retry_delay)
            retry_delay = min(retry_delay * 2.0, 60.0)


async def monitor_feed_failover(app: FastAPI, store: FreyrEventStore) -> None:
    """Fail over on stale Binance live trades and restore primary only after live validation."""
    stale_checks = 0
    while True:
        try:
            await asyncio.sleep(15.0)
            engine: OrderflowSystem = app.state.engine
            market = _market_data_status(engine)

            if app.state.data_source == DataSource.BINANCE:
                fresh = bool(engine._running and market["trade_fresh"])
                stale_checks = 0 if fresh else stale_checks + 1
                if stale_checks < 4:
                    continue
                logger.warning(
                    "Binance XAUUSDT live trades stale for 60 seconds; switching to Hyperliquid xyz:GOLD"
                )
                await _switch_gold_engine(
                    app, store, DataSource.HYPERLIQUID,
                    "Binance live trade feed was stale for at least 60 seconds.",
                )
                stale_checks = 0
                app.state.primary_recovery_checks = 0
                app.state.next_primary_probe_ms = int(time.time() * 1000) + 60_000
                continue

            # Keep Hyperliquid running while Binance is probed once per minute.
            now_ms = int(time.time() * 1000)
            if now_ms < int(getattr(app.state, "next_primary_probe_ms", 0) or 0):
                continue
            app.state.next_primary_probe_ms = now_ms + 60_000
            recovered = await probe_gold_data_source()
            if recovered != DataSource.BINANCE:
                app.state.primary_recovery_checks = 0
                logger.info("Binance recovery probe failed; retaining Hyperliquid degraded mode")
                continue

            app.state.primary_recovery_checks = int(
                getattr(app.state, "primary_recovery_checks", 0)
            ) + 1
            if app.state.primary_recovery_checks < 3:
                logger.info(
                    "Binance recovery probe %s/3 passed; retaining Hyperliquid",
                    app.state.primary_recovery_checks,
                )
                continue

            # A symbol-list response is not proof of a working stream. Start a candidate
            # engine and require fresh observed trade timestamps before touching fallback.
            candidate = build_gold_engine(DataSource.BINANCE, store)
            candidate_task = asyncio.create_task(
                candidate.start(), name="modflow-gold-binance-recovery-candidate"
            )
            await asyncio.sleep(20.0)
            candidate_market = _market_data_status(candidate)
            if not candidate._running or not candidate_market["trade_fresh"]:
                try:
                    await candidate.stop()
                except Exception:
                    logger.exception("Failed to stop Binance recovery candidate")
                if not candidate_task.done():
                    candidate_task.cancel()
                await asyncio.gather(candidate_task, return_exceptions=True)
                app.state.primary_recovery_checks = 0
                logger.warning(
                    "Binance symbol probe passed but live trade stream failed freshness validation; keeping Hyperliquid"
                )
                continue

            # The candidate has live trades. Only now replace the active fallback engine.
            fallback = app.state.engine
            fallback_task = app.state.engine_task
            try:
                await fallback.stop()
            except Exception:
                logger.exception("Failed to stop Hyperliquid engine after Binance recovery")
            if not fallback_task.done():
                fallback_task.cancel()
            await asyncio.gather(fallback_task, return_exceptions=True)

            app.state.engine = candidate
            app.state.data_source = DataSource.BINANCE
            app.state.market_source = "Binance USDⓈ-M XAUUSDT"
            app.state.degraded_reason = ""
            app.state.engine_task = candidate_task
            app.state.primary_recovery_checks = 0
            app.state.next_primary_probe_ms = int(time.time() * 1000) + 300_000
            logger.info(
                "ModFlow recovered to Binance primary after three probes and fresh live-trade validation; mode=%s",
                _operating_mode(DataSource.BINANCE, candidate_market),
            )

        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("ModFlow feed failover/recovery monitor failed")
            await asyncio.sleep(15.0)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # A hosted worker must never start the desktop dashboard or bind its local-only API.
    runtime_settings.DASHBOARD.enabled = False
    runtime_settings.DB_PATH = os.environ.get("MODFLOW_DB_PATH", "/data/modflow.db")
    os.environ.setdefault("FREYR_MODFLOW_SESSIONS_ONLY", "1")
    store = FreyrEventStore(os.environ.get("MODFLOW_EVENT_DB_PATH", "/data/modflow-events.sqlite3"))
    reset_on_start = os.environ.get("FREYR_RESET_STATE_ON_START", "0") == "1"
    if reset_on_start:
        counts = store.clear_signal_state()
        logger.warning("One-time Freyr signal-state reset: cleared ModFlow event store %s", counts)
    source = await probe_gold_data_source()
    engine = build_gold_engine(source, store)

    # Seed verified closed M1 history before the live feed starts. Without this,
    # the daily timeframe would be empty after a restart and the entry gate must
    # correctly reject every candidate until enough history accumulates.
    pipeline = engine.pipelines.get("XAUUSDT")
    if pipeline is not None:
        try:
            historical, history_source, _failures = await asyncio.to_thread(
                fetch_verified_analysis_history, source
            )
            loaded = pipeline.candle_builder.load_historical_candles(historical)
            logger.info(
                "Hosted Gold MTF history seeded: source=%s fetched=%d loaded=%d retained=%d",
                history_source.value, len(historical), loaded,
                len(pipeline.candle_builder.get_recent_candles(ANALYSIS_CANDLE_HISTORY)),
            )
        except Exception:
            logger.exception(
                "Hosted Gold MTF history backfill unavailable; new entries remain fail-closed"
            )

    app.state.event_store = store
    app.state.engine = engine
    app.state.data_source = source
    app.state.market_source = "Binance USDⓈ-M XAUUSDT" if source == DataSource.BINANCE else "Hyperliquid xyz:GOLD"
    app.state.degraded_reason = (
        "" if source == DataSource.BINANCE
        else "Binance XAUUSDT was unavailable during startup; using Hyperliquid fallback."
    )
    app.state.primary_recovery_checks = 0
    app.state.next_primary_probe_ms = int(time.time() * 1000) + 60_000
    app.state.engine_task = asyncio.create_task(engine.start(), name="modflow-gold-engine")
    app.state.milestone_task = asyncio.create_task(
        monitor_trade_milestones(app, store), name="modflow-gold-milestones"
    )
    app.state.failover_task = asyncio.create_task(
        monitor_feed_failover(app, store), name="modflow-gold-feed-failover"
    )
    app.state.webhook_task = asyncio.create_task(
        dispatch_freyr_events(store), name="modflow-freyr-event-dispatcher"
    )
    if reset_on_start:
        reset_url = os.environ.get("FREYR_WEBHOOK_URL", "").strip()
        reset_secret = (os.environ.get("FREYR_MODFLOW_SHARED_SECRET", "") or os.environ.get("FREYR_CRON_SECRET", "")).strip()
        if reset_url and reset_secret:
            app.state.reset_task = asyncio.create_task(
                reset_freyr_signal_state_once(reset_url, reset_secret),
                name="modflow-freyr-one-time-reset",
            )
        else:
            logger.error("One-time signal reset was armed but FREYR_WEBHOOK_URL/FREYR_CRON_SECRET is missing")
    try:
        yield
    finally:
        for task_name in ("failover_task", "milestone_task", "webhook_task", "reset_task"):
            task = getattr(app.state, task_name, None)
            if task is not None and not task.done():
                task.cancel()
            if task is not None:
                await asyncio.gather(task, return_exceptions=True)
        current_engine: OrderflowSystem = app.state.engine
        try:
            await current_engine.stop()
        finally:
            task = app.state.engine_task
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            store.close()


app = FastAPI(
    title="ModFlow Freyr Engine",
    version="1.0.0",
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
    lifespan=lifespan,
)


def _health_snapshot(request: Request) -> tuple[dict[str, Any], bool, bool]:
    """Separate process liveness from market-data readiness and report operating mode."""
    engine: OrderflowSystem | None = getattr(request.app.state, "engine", None)
    if engine is None:
        return {"ok": False, "live": False, "ready": False, "engine": "stopped"}, False, False
    pipeline = engine.pipelines.get("XAUUSDT")
    if pipeline is None:
        return {
            "ok": False, "live": False, "ready": False, "engine": "misconfigured",
            "symbol": "XAUUSDT",
        }, False, False

    market = _market_data_status(engine)
    store: FreyrEventStore = request.app.state.event_store
    live = bool(engine._running)
    ready = bool(live and store.healthy and market["trade_fresh"])
    mode = _operating_mode(request.app.state.data_source, market)
    degraded_reason = str(getattr(request.app.state, "degraded_reason", "") or "")
    if mode == "degraded" and not degraded_reason:
        if not market["trade_fresh"]:
            degraded_reason = "Live trade data is stale; signal publication is blocked."
        elif not market["orderbook_fresh"]:
            degraded_reason = "Live trade data is available, but the order book is stale or unavailable."
        else:
            degraded_reason = "Hyperliquid fallback is active."
    payload = {
        "ok": ready,
        "live": live,
        "ready": ready,
        "publication_enabled": ready,
        "operating_mode": mode,
        "degraded_reason": degraded_reason or None,
        "event_store_healthy": store.healthy,
        "market_data_fresh": market["trade_fresh"],
        "trade_data_fresh": market["trade_fresh"],
        "orderbook_fresh": market["orderbook_fresh"],
        "webhook_configured": bool(os.environ.get("FREYR_WEBHOOK_ENABLED", "0") == "1"
                                   and os.environ.get("FREYR_WEBHOOK_URL")
                                   and os.environ.get("FREYR_CRON_SECRET")),
        "engine": "running" if engine._running else "starting",
        "symbol": "XAUUSD",
        "source": request.app.state.market_source,
        "ticks": pipeline._tick_count,
        "last_tick_at": market["last_tick_at"],
        "trade_data_age_ms": market["tick_age_ms"],
        "last_candle_at": market["last_candle_at"],
        "candle_age_ms": market["candle_age_ms"],
        "orderbook_age_ms": market["orderbook_age_ms"],
        "generated_at": int(time.time() * 1000),
    }
    return payload, live, ready

@app.get("/health")
async def health(request: Request):
    """Liveness endpoint used by Render; market-data gaps must not restart the process."""
    payload, live, _ready = _health_snapshot(request)
    return JSONResponse(payload, status_code=200 if live else 503)


@app.get("/ready")
async def readiness(request: Request):
    """Strict readiness endpoint; stale/missing market data remains fail-closed."""
    payload, _live, ready = _health_snapshot(request)
    return JSONResponse(payload, status_code=200 if ready else 503)


@app.get("/v1/signals")
async def signals(
    request: Request,
    x_freyr_timestamp: str = Header(default=""),
    x_freyr_nonce: str = Header(default=""),
    x_freyr_signature: str = Header(default=""),
):
    if not _verify_request("GET", "/v1/signals", x_freyr_timestamp, x_freyr_nonce, x_freyr_signature):
        raise HTTPException(status_code=401, detail="Invalid or expired ModFlow signature")

    store: FreyrEventStore = request.app.state.event_store
    try:
        if not store.claim_nonce(x_freyr_nonce):
            raise HTTPException(status_code=401, detail="Replayed ModFlow request nonce")
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("ModFlow nonce store unavailable")
        raise HTTPException(status_code=503, detail="ModFlow authentication store unavailable") from exc

    engine: OrderflowSystem | None = getattr(request.app.state, "engine", None)
    if engine is None or not engine._running:
        raise HTTPException(status_code=503, detail="ModFlow engine is not running")
    pipeline = engine.pipelines.get("XAUUSDT")
    market = _market_data_status(engine)
    observed_ms = market["last_tick_at"] or 0
    age_ms = market["tick_age_ms"]
    if pipeline is None or not market["trade_fresh"]:
        raise HTTPException(status_code=503, detail="Gold live trade data is unavailable or stale; publication is blocked")

    if not store.healthy:
        raise HTTPException(status_code=503, detail="ModFlow event store is unhealthy; publication is blocked")
    rows = store.latest_events(MAX_SIGNAL_ROWS)
    active_trade = engine.aggregator.get_active_trade("XAUUSDT")
    bias = pipeline.profile_framing.current_bias

    # Rate-limited production diagnostics make a quiet engine explainable without
    # flooding logs or changing any entry/publication decision.
    diagnostic_now_ms = int(time.time() * 1000)
    last_diagnostic_ms = int(getattr(request.app.state, "last_signal_diagnostic_log_ms", 0) or 0)
    if diagnostic_now_ms - last_diagnostic_ms >= 60_000:
        request.app.state.last_signal_diagnostic_log_ms = diagnostic_now_ms
        pipeline_stats = pipeline.stats
        logger.warning(
            "ModFlow live signal diagnostics %s",
            json.dumps({
                "symbol": "XAUUSDT",
                "source": request.app.state.market_source,
                "operating_mode": _operating_mode(request.app.state.data_source, market),
                "trade_fresh": market["trade_fresh"],
                "tick_age_ms": market["tick_age_ms"],
                "orderbook_fresh": market["orderbook_fresh"],
                "ticks": pipeline_stats.get("ticks", 0),
                "candles": pipeline_stats.get("candles", 0),
                "pattern_diagnostics": pipeline_stats.get("pattern_diagnostics", {}),
                "profile_diagnostics": pipeline_stats.get("profile_diagnostics", {}),
                "signal_diagnostics": engine.aggregator.diagnostics_snapshot(),
                "qualified_levels": len(bias.qualified_levels) if bias is not None else 0,
                "stored_events": len(rows),
                "active_trade": active_trade is not None,
            }, separators=(",", ":")),
        )
    location_map = None
    if bias is not None:
        location_map = {
            "session_date": bias.date,
            "direction": bias.direction.value,
            "profile_shape": bias.profile_shape,
            "current_price": float(pipeline.current_price),
            "poc": float(bias.poc),
            "vah": float(bias.vah),
            "val": float(bias.val),
            "levels": [{
                "price": float(level.price),
                "level_type": level.level_type.value,
                "direction": level.direction.value,
                "strength": float(level.strength),
                "source_dates": list(level.source_dates),
                "notes": level.notes,
            } for level in bias.qualified_levels],
        }
    return _signed_json_response({
        "ok": True,
        "engine": "modflow",
        "symbol": "XAUUSD",
        "source": request.app.state.market_source,
        "operating_mode": _operating_mode(request.app.state.data_source, market),
        "publication_enabled": True,
        "orderbook_fresh": market["orderbook_fresh"],
        "webhook_configured": bool(os.environ.get("FREYR_WEBHOOK_URL") and os.environ.get("FREYR_CRON_SECRET")),
        "observed_at": observed_ms,
        "data_age_ms": age_ms,
        "signals": [_json_value(row) for row in rows],
        "pending_events": [_json_value(row) for row in store.pending_events()],
        "active_trade": _json_value(active_trade) if active_trade is not None else None,
        "signal_diagnostics": engine.aggregator.diagnostics_snapshot(),
        "pattern_diagnostics": pipeline.stats.get("pattern_diagnostics", {}),
        "profile_diagnostics": pipeline.stats.get("profile_diagnostics", {}),
        "location_map": location_map,
        "market_data_classification": "Venue gold-perpetual order flow proxy; not the centralized COMEX GC order book.",
        "generated_at": int(time.time() * 1000),
    }, x_freyr_timestamp, x_freyr_nonce)


@app.get("/v1/analysis/market-data")
async def analysis_market_data(
    request: Request,
    x_freyr_timestamp: str = Header(default=""),
    x_freyr_nonce: str = Header(default=""),
    x_freyr_signature: str = Header(default=""),
):
    """Authenticated read-only XAUUSD candles and live L2 for Freyr's screenshot-review engines."""
    path = "/v1/analysis/market-data"
    if not _verify_request("GET", path, x_freyr_timestamp, x_freyr_nonce, x_freyr_signature):
        raise HTTPException(status_code=401, detail="Invalid or expired ModFlow signature")

    store: FreyrEventStore = request.app.state.event_store
    try:
        if not store.claim_nonce(x_freyr_nonce):
            raise HTTPException(status_code=401, detail="Replayed ModFlow request nonce")
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception("ModFlow analysis nonce store unavailable")
        raise HTTPException(status_code=503, detail="ModFlow authentication store unavailable") from exc

    engine: OrderflowSystem | None = getattr(request.app.state, "engine", None)
    if engine is None or not engine._running:
        raise HTTPException(status_code=503, detail="ModFlow engine is not running")
    pipeline = engine.pipelines.get("XAUUSDT")
    market = _market_data_status(engine)
    observed_ms = market["last_tick_at"] or 0
    age_ms = market["tick_age_ms"]
    if pipeline is None or not market["trade_fresh"]:
        raise HTTPException(status_code=503, detail="Gold live trade data is unavailable or stale")
    if not store.healthy:
        raise HTTPException(status_code=503, detail="ModFlow event store is unhealthy")

    # Screenshot analysis needs 33 completed daily bars. Keep 52,000 closed M1 bars,
    # enough for 33 x 1,440 minutes plus a small buffer.
    candles = pipeline.candle_builder.get_recent_candles(ANALYSIS_CANDLE_HISTORY)
    if len(candles) < ANALYSIS_MIN_HISTORY:
        async with ANALYSIS_HISTORY_LOCK:
            candles = pipeline.candle_builder.get_recent_candles(ANALYSIS_CANDLE_HISTORY)
            if len(candles) < ANALYSIS_MIN_HISTORY:
                try:
                    historical, history_source, source_failures = await asyncio.to_thread(
                        fetch_verified_analysis_history, request.app.state.data_source
                    )
                    loaded = pipeline.candle_builder.load_historical_candles(historical)
                    candles = pipeline.candle_builder.get_recent_candles(ANALYSIS_CANDLE_HISTORY)
                    logger.info(
                        "Screenshot history backfill complete: source=%s fetched=%d loaded=%d retained=%d",
                        history_source.value, len(historical), loaded, len(candles),
                    )
                except Exception as exc:
                    logger.exception("ModFlow screenshot-analysis history backfill unavailable")
                    detail = (
                        "ModFlow could not load the required verified candle history "
                        f"(preferred_source={request.app.state.data_source.value}; "
                        f"required={ANALYSIS_MIN_HISTORY} closed 1m candles (33 daily bars); "
                        f"reason={str(exc)[:220]})"
                    )
                    raise HTTPException(status_code=503, detail=detail) from exc
    if len(candles) < ANALYSIS_MIN_HISTORY:
        raise HTTPException(status_code=503, detail="ModFlow has insufficient closed candle history")
    analysis_candles = _news_analysis_candle_window(candles)
    if len(analysis_candles) < 900:
        raise HTTPException(status_code=503, detail="ModFlow has insufficient recent closed candle history for news analysis")
    book = pipeline.orderbook_tracker.latest_snapshot
    book_age_ms = max(0, int(time.time() * 1000) - int(book.timestamp_ms)) if book else None
    live_book = book if book is not None and not book.stale and book_age_ms is not None and book_age_ms <= 60_000 else None

    return _signed_json_response({
        "ok": True,
        "engine": "modflow",
        "symbol": "XAUUSD",
        "provider_symbol": "XAUUSDT",
        "timeframe": "1m",
        "candle_window": "last 1800 completed 1m bars",
        "current_price": float(pipeline.current_price),
        "last_tick_at": int(market["last_tick_at"] or 0),
        "source": request.app.state.market_source,
        "operating_mode": _operating_mode(request.app.state.data_source, market),
        "orderbook_fresh": market["orderbook_fresh"],
        "observed_at": observed_ms,
        "data_age_ms": age_ms,
        "candles": [{
            "timestamp_ms": int(candle.timestamp_ms), "open": float(candle.open), "high": float(candle.high),
            "low": float(candle.low), "close": float(candle.close), "volume": float(candle.volume),
            "buy_volume": float(candle.buy_volume), "sell_volume": float(candle.sell_volume),
        } for candle in analysis_candles],
        "orderbook": _json_value(live_book) if live_book is not None else None,
        "orderbook_age_ms": book_age_ms if live_book is not None else None,
        "generated_at": int(time.time() * 1000),
    }, x_freyr_timestamp, x_freyr_nonce, path=path)
