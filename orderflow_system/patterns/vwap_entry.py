"""VWAP break/retest/rejection entry detector for completed 15-minute candles."""
from __future__ import annotations

from typing import Any

from orderflow_system.data.models import Candle, Signal, SignalType, Side


def _bull_rejection(c: Candle, level: float) -> bool:
    span = max(c.high - c.low, 1e-9)
    wick = min(c.open, c.close) - c.low
    return c.low <= level and c.close > level and c.close > c.open and wick / span >= 0.25


def _bear_rejection(c: Candle, level: float) -> bool:
    span = max(c.high - c.low, 1e-9)
    wick = c.high - max(c.open, c.close)
    return c.high >= level and c.close < level and c.close < c.open and wick / span >= 0.25


def detect_vwap_entry(
    candles: list[Candle],
    snapshot: dict[str, Any],
    tick_size: float = 0.1,
    absorption_confirmed: bool = False,
) -> Signal | None:
    """Return only a closed-bar VWAP setup; delta flip and absorption are optional bonuses."""
    if len(candles) < 4:
        return None
    vwap = float(snapshot.get("vwap") or 0.0)
    bands = snapshot.get("bands") or []
    if vwap <= 0 or not bands:
        return None
    band = next((item for item in bands if float(item.get("k", 0)) == 1.0), bands[0])
    upper = float(band.get("upper") or 0.0)
    lower = float(band.get("lower") or 0.0)
    if upper <= vwap or lower >= vwap:
        return None
    a, b, c, d = candles[-4:]
    candidates = [
        ("UPPER_BAND_REJECTION_SELL", Side.SELL,
         a.close >= upper and b.close < upper and c.high >= upper and c.close < upper and _bear_rejection(d, upper), upper),
        ("VWAP_RECLAIM_BUY", Side.BUY,
         a.close < vwap and b.close > vwap and c.low <= vwap and c.close > vwap and _bull_rejection(d, vwap), vwap),
        ("VWAP_BREAKDOWN_SELL", Side.SELL,
         a.close > vwap and b.close < vwap and c.high >= vwap and c.close < vwap and _bear_rejection(d, vwap), vwap),
        ("LOWER_BAND_REJECTION_BUY", Side.BUY,
         c.low <= lower and _bull_rejection(d, lower), lower),
        ("UPPER_BAND_BREAKOUT_BUY", Side.BUY,
         a.close <= upper and b.close > upper and c.low <= upper and c.close > upper and _bull_rejection(d, upper), upper),
        ("LOWER_BAND_BREAKDOWN_SELL", Side.SELL,
         a.close >= lower and b.close < lower and c.high >= lower and c.close < lower and _bear_rejection(d, lower), lower),
    ]
    for name, side, confirmed, level in candidates:
        if not confirmed:
            continue
        delta_flip = (
            len(candles) >= 2 and candles[-2].delta * d.delta < 0 and
            ((side == Side.BUY and d.delta > 0) or (side == Side.SELL and d.delta < 0))
        )
        strength = min(95.0, 70.0 + (10.0 if delta_flip else 0.0) + (10.0 if absorption_confirmed else 0.0))
        return Signal(
            timestamp_ms=d.timestamp_ms + 900_000,
            signal_type=SignalType.VWAP,
            direction=side,
            price_level=level,
            strength=strength,
            details={
                "setup": name,
                "vwap": vwap,
                "upper_band": upper,
                "lower_band": lower,
                "rejection_high": d.high,
                "rejection_low": d.low,
                "delta_flip_confluence": delta_flip,
                "absorption_confluence": absorption_confirmed,
                "entry_rule": "Enter only after the completed 15M rejection candle closes.",
                "risk_reward": 1.8,
            },
        )
    return None
