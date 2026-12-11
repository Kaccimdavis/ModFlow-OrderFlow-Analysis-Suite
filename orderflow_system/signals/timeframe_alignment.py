"""Four-timeframe trend alignment for hosted Freyr Gold entries.

Only completed M1-derived candles are used. A timeframe is directional when its
last close is on the same side of EMA20 as the EMA20 slope over five bars.
"""
from __future__ import annotations

import math
import time
from collections import defaultdict
from typing import Any

TIMEFRAMES = {
    "1d": (86_400_000, 1_080),
    "4h": (14_400_000, 180),
    "1h": (3_600_000, 48),
    "15m": (900_000, 12),
}
MIN_TREND_BARS = 25


def _ema(values: list[float], period: int = 20) -> list[float]:
    alpha = 2.0 / (period + 1.0)
    result = [values[0]]
    for value in values[1:]:
        result.append(alpha * value + (1.0 - alpha) * result[-1])
    return result


def evaluate_timeframe_alignment(candles: list[Any], now_ms: int | None = None) -> dict[str, Any]:
    """Return directional alignment for 1D, 4H, 1H and 15M completed bars."""
    now = int(now_ms if now_ms is not None else time.time() * 1000)
    grouped: dict[str, dict[int, list[Any]]] = {
        name: defaultdict(list) for name in TIMEFRAMES
    }
    for candle in candles:
        timestamp = int(getattr(candle, "timestamp_ms", 0) or 0)
        if timestamp <= 0:
            continue
        for name, (duration, _minimum) in TIMEFRAMES.items():
            bucket = timestamp // duration * duration
            if bucket + duration <= now:
                grouped[name][bucket].append(candle)

    readings: dict[str, dict[str, Any]] = {}
    for name, (_duration, minimum_minutes) in TIMEFRAMES.items():
        bars: list[tuple[int, float]] = []
        for start, items in sorted(grouped[name].items()):
            if len(items) < minimum_minutes:
                continue
            ordered = sorted(items, key=lambda item: int(item.timestamp_ms))
            close = float(ordered[-1].close)
            if math.isfinite(close) and close > 0:
                bars.append((start, close))
        direction = "neutral"
        if len(bars) >= MIN_TREND_BARS:
            closes = [value for _start, value in bars]
            ema_values = _ema(closes)
            last_ema, prior_ema = ema_values[-1], ema_values[-5]
            if closes[-1] > last_ema and last_ema > prior_ema:
                direction = "buy"
            elif closes[-1] < last_ema and last_ema < prior_ema:
                direction = "sell"
        readings[name] = {"direction": direction, "bars": len(bars)}

    buy = sum(item["direction"] == "buy" for item in readings.values())
    sell = sum(item["direction"] == "sell" for item in readings.values())
    # All four readings must have enough completed bars to be meaningful.
    # Once available, only 2 of 4 need to align; the other two may disagree or be neutral.
    # A tie (2 buy / 2 sell) is neutral because there is no directional majority.
    history_complete = all(item["bars"] >= MIN_TREND_BARS for item in readings.values())
    direction = (
        "buy" if history_complete and buy >= 2 and buy > sell
        else "sell" if history_complete and sell >= 2 and sell > buy
        else "neutral"
    )
    return {
        "direction": direction,
        "aligned_count": max(buy, sell) if direction != "neutral" else 0,
        "timeframes": readings,
    }
