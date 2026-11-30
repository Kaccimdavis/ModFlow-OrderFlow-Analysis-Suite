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
import os
import time
from contextlib import asynccontextmanager
from enum import Enum
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse

from orderflow_system.config import settings as runtime_settings
from orderflow_system.config.settings import DataSource, get_gold_config
from orderflow_system.main import OrderflowSystem

SIGNATURE_WINDOW_SECONDS = 60
MAX_SIGNAL_ROWS = 100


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


def _verify_request(method: str, path: str, timestamp: str, signature: str) -> bool:
    secret = os.environ.get("FREYR_MODFLOW_SHARED_SECRET", "")
    if len(secret) < 32 or not timestamp or not signature:
        return False
    try:
        request_time = int(timestamp)
    except (TypeError, ValueError):
        return False
    now = int(time.time())
    if abs(now - request_time) > SIGNATURE_WINDOW_SECONDS:
        return False
    canonical = f"{timestamp}\n{method.upper()}\n{path}\n".encode("utf-8")
    expected = hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # A hosted worker must never start the desktop dashboard or bind its local-only API.
    runtime_settings.DASHBOARD.enabled = False
    runtime_settings.DB_PATH = os.environ.get("MODFLOW_DB_PATH", "/data/modflow.db")
    os.environ.setdefault("FREYR_MODFLOW_SESSIONS_ONLY", "1")
    engine = OrderflowSystem(
        instruments=[get_gold_config()],
        data_source=DataSource.HYPERLIQUID,
    )
    app.state.engine = engine
    app.state.engine_task = asyncio.create_task(engine.start(), name="modflow-gold-engine")
    try:
        yield
    finally:
        await engine.stop()
        task = app.state.engine_task
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


app = FastAPI(
    title="ModFlow Freyr Engine",
    version="1.0.0",
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
    lifespan=lifespan,
)


@app.get("/health")
async def health(request: Request):
    engine: OrderflowSystem | None = getattr(request.app.state, "engine", None)
    if engine is None:
        return JSONResponse({"ok": False, "engine": "stopped"}, status_code=503)
    pipeline = engine.pipelines.get("XAUUSDT")
    if pipeline is None:
        return JSONResponse({"ok": False, "engine": "misconfigured", "symbol": "XAUUSDT"}, status_code=503)
    latest = engine._last_candles.get("XAUUSDT")
    observed_ms = int(latest.timestamp_ms) if latest else 0
    age_ms = max(0, int(time.time() * 1000) - observed_ms) if observed_ms else None
    live = bool(engine._running and pipeline._tick_count > 0 and age_ms is not None and age_ms <= 180_000)
    payload = {
        "ok": live,
        "engine": "running" if engine._running else "starting",
        "symbol": "XAUUSD",
        "source": "Hyperliquid xyz:GOLD",
        "ticks": pipeline._tick_count,
        "last_candle_at": observed_ms or None,
        "data_age_ms": age_ms,
        "generated_at": int(time.time() * 1000),
    }
    return JSONResponse(payload, status_code=200 if live else 503)


@app.get("/v1/signals")
async def signals(
    request: Request,
    x_freyr_timestamp: str = Header(default=""),
    x_freyr_signature: str = Header(default=""),
):
    if not _verify_request("GET", "/v1/signals", x_freyr_timestamp, x_freyr_signature):
        raise HTTPException(status_code=401, detail="Invalid or expired ModFlow signature")

    engine: OrderflowSystem | None = getattr(request.app.state, "engine", None)
    if engine is None or not engine._running:
        raise HTTPException(status_code=503, detail="ModFlow engine is not running")
    pipeline = engine.pipelines.get("XAUUSDT")
    latest = engine._last_candles.get("XAUUSDT")
    observed_ms = int(latest.timestamp_ms) if latest else 0
    age_ms = max(0, int(time.time() * 1000) - observed_ms) if observed_ms else None
    if pipeline is None or pipeline._tick_count <= 0 or age_ms is None or age_ms > 180_000:
        raise HTTPException(status_code=503, detail="Gold market data is unavailable or stale; publication is blocked")

    rows = list(engine.aggregator._signal_history[-MAX_SIGNAL_ROWS:])
    active_trade = engine.aggregator.get_active_trade("XAUUSDT")
    return {
        "ok": True,
        "engine": "modflow",
        "symbol": "XAUUSD",
        "source": "Hyperliquid xyz:GOLD",
        "observed_at": observed_ms,
        "data_age_ms": age_ms,
        "signals": [_json_value(row) for row in rows],
        "active_trade": _json_value(active_trade) if active_trade is not None else None,
        "generated_at": int(time.time() * 1000),
    }
