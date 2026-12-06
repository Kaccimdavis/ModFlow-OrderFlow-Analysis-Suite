"""Authenticated, read-only signal bridge for Freyr.

The desktop ModFlow process remains the decision engine. This endpoint exposes only
its own live XAUUSD trade state; it never creates signals or reconstructs exits.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import threading
import time
from typing import Any

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import Response

router = APIRouter(tags=["freyr-bridge"])
_NONCES: dict[str, float] = {}
_NONCE_LOCK = threading.Lock()
_MAX_NONCES = 10_000
_MAX_AGE_MS = 180_000
_CLOCK_SKEW_S = 60


def _secret() -> bytes:
    value = os.environ.get("FREYR_MODFLOW_SHARED_SECRET", "").strip()
    if len(value) < 32:
        raise HTTPException(status_code=503, detail="Freyr bridge secret is not configured")
    return value.encode("utf-8")


def _verify_request(timestamp: str, nonce: str, signature: str, secret: bytes) -> None:
    try:
        issued = int(timestamp)
    except (TypeError, ValueError):
        raise HTTPException(status_code=401, detail="Invalid request timestamp")
    now = int(time.time())
    if abs(now - issued) > _CLOCK_SKEW_S or not nonce or len(nonce) > 128:
        raise HTTPException(status_code=401, detail="Expired or invalid request")
    canonical = f"{timestamp}\n{nonce}\nGET\n/v1/signals\n".encode()
    expected = hmac.new(secret, canonical, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, signature.lower()):
        raise HTTPException(status_code=401, detail="Invalid request signature")
    with _NONCE_LOCK:
        expired = [key for key, expiry in _NONCES.items() if expiry < time.time()]
        for key in expired:
            _NONCES.pop(key, None)
        if nonce in _NONCES:
            raise HTTPException(status_code=401, detail="Request nonce already used")
        if len(_NONCES) >= _MAX_NONCES:
            # Fail closed rather than evicting a still-valid nonce and allowing replay.
            raise HTTPException(status_code=503, detail="Bridge replay cache is full")
        _NONCES[nonce] = time.time() + _CLOCK_SKEW_S


def _enum_value(value: Any) -> str:
    return str(getattr(value, "value", value))


def _event_payload(aggregate: Any) -> dict[str, Any]:
    direction = _enum_value(aggregate.direction).lower()
    if direction not in ("buy", "sell"):
        raise HTTPException(status_code=503, detail="ModFlow produced an unsupported direction")
    evidence = []
    for item in list(getattr(aggregate, "signals", []) or []):
        evidence.append({
            "timestamp_ms": int(item.timestamp_ms),
            "signal_type": _enum_value(item.signal_type),
            "direction": _enum_value(item.direction).lower(),
            "price_level": float(item.price_level),
            "strength": float(item.strength),
            "details": dict(getattr(item, "details", {}) or {}),
        })
    payload = {
        "timestamp_ms": int(aggregate.timestamp_ms),
        "symbol": "XAUUSDT",
        "direction": direction,
        "composite_score": float(aggregate.composite_score),
        "action": str(aggregate.action),
        "entry_price": float(aggregate.entry_price),
        "suggested_sl": float(aggregate.suggested_sl),
        "suggested_tp": float(aggregate.suggested_tp),
        "risk_reward": float(aggregate.risk_reward),
        "observed_price": float(getattr(aggregate, "observed_price", 0.0) or 0.0),
        "notes": str(getattr(aggregate, "notes", "") or ""),
        "signals": evidence,
    }
    identity = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
    payload["event_id"] = hashlib.sha256(identity.encode()).hexdigest()
    return payload


def _active_trade(system: Any, symbol: str) -> dict[str, Any] | None:
    trade = system.aggregator.get_active_trade(symbol)
    if trade is None:
        return None
    return {
        "instrument": "XAUUSD",
        "direction": _enum_value(trade.direction).lower(),
        "phase": _enum_value(trade.phase),
        "entry_time_ms": int(getattr(trade, "entry_time_ms", 0) or 0),
        "entry_price": float(getattr(trade, "entry_price", 0.0) or 0.0),
        "stop_loss": float(getattr(trade, "stop_loss", 0.0) or 0.0),
        "take_profit": float(getattr(trade, "take_profit", 0.0) or 0.0),
        "rr_ratio": float(getattr(trade, "rr_ratio", 0.0) or 0.0),
    }


def _snapshot() -> dict[str, Any]:
    from orderflow_system.desktop import engine as engine_mod

    system = getattr(engine_mod.engine, "system", None)
    if system is None or not bool(getattr(system, "_running", False)):
        raise HTTPException(status_code=503, detail="ModFlow engine is not running")
    symbol = next((name for name in ("XAUUSDT", "XAUUSD") if name in system.pipelines), None)
    if symbol is None:
        raise HTTPException(status_code=503, detail="XAUUSD is not enabled in ModFlow")
    ticks = system.recent_ticks(symbol, count=1)
    if not ticks:
        raise HTTPException(status_code=503, detail="ModFlow has no live XAUUSD tick")
    latest = ticks[-1]
    observed_at = int(latest.timestamp_ms)
    now_ms = int(time.time() * 1000)
    age_ms = max(0, now_ms - observed_at)
    if age_ms > _MAX_AGE_MS:
        raise HTTPException(status_code=503, detail=f"XAUUSD market data is stale ({age_ms} ms)")
    history = list(getattr(system.aggregator, "_signal_history", []) or [])
    entries = [_event_payload(item) for item in history
               if str(getattr(item, "symbol", "")).upper() in ("XAUUSDT", "XAUUSD")
               and str(getattr(item, "action", "")).lower() == "enter"
               and now_ms - int(getattr(item, "timestamp_ms", 0) or 0) <= 86_400_000]
    active = _active_trade(system, symbol)
    return {
        "ok": True,
        "engine": "modflow",
        "symbol": "XAUUSD",
        "source": "modflow-live-engine",
        "webhook_configured": False,
        "observed_at": observed_at,
        "data_age_ms": age_ms,
        "signals": entries[-100:],
        "pending_events": [],
        "active_trade": active,
        "generated_at": now_ms,
    }


@router.get("/v1/signals")
async def freyr_signals(
    request: Request,
    x_freyr_timestamp: str = Header(default=""),
    x_freyr_nonce: str = Header(default=""),
    x_freyr_signature: str = Header(default=""),
) -> Response:
    """Return a fresh signed snapshot; never return demo, cached or stale market data."""
    secret = _secret()
    _verify_request(x_freyr_timestamp, x_freyr_nonce, x_freyr_signature, secret)
    payload = _snapshot()
    body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
    digest = hashlib.sha256(body).hexdigest()
    canonical = (
        f"{x_freyr_timestamp}\n{x_freyr_nonce}\nGET\n/v1/signals\n{digest}\n"
    ).encode()
    signature = hmac.new(secret, canonical, hashlib.sha256).hexdigest()
    return Response(
        content=body,
        media_type="application/json",
        headers={
            "Cache-Control": "no-store",
            "x-modflow-timestamp": x_freyr_timestamp,
            "x-modflow-nonce": x_freyr_nonce,
            "x-modflow-content-sha256": digest,
            "x-modflow-signature": signature,
        },
    )
