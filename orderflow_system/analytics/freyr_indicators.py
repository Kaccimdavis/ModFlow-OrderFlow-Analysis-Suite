"""Freyr-facing order-flow indicator calculations with explicit data provenance.

Candle-derived VWAP is an estimate, not trade-by-trade VWAP. Footprints and
historical liquidity heatmaps are deliberately unavailable unless actual
trade-at-price and timestamped L2 history are supplied.
"""
from __future__ import annotations

from collections import defaultdict
from math import isfinite
from typing import Any, Iterable


def candle_vwap(candles: Iterable[Any]) -> dict[str, Any]:
    """Return volume-weighted typical-price estimate from closed candles."""
    numerator = denominator = 0.0
    points = []
    for candle in candles:
        high = float(candle.high)
        low = float(candle.low)
        close = float(candle.close)
        volume = float(candle.volume)
        if not all(isfinite(v) for v in (high, low, close, volume)) or volume <= 0:
            continue
        typical = (high + low + close) / 3.0
        numerator += typical * volume
        denominator += volume
        points.append({"timestamp_ms": int(candle.timestamp_ms),
                       "vwap": numerator / denominator})
    return {
        "value": numerator / denominator if denominator else None,
        "points": points,
        "volume": denominator,
        "method": "candle_typical_price",
        "quality": "estimated" if denominator else "unavailable",
        "note": "Candle-based estimate; exact VWAP requires trade-by-trade executions.",
    }


def trade_vwap(trades: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Calculate exact execution VWAP from the retained live trade tape."""
    numerator = denominator = 0.0
    points = []
    for trade in trades:
        try:
            price, size = float(trade["price"]), float(trade["size"])
            timestamp = int(trade.get("timestamp_ms") or 0)
            if not isfinite(price) or not isfinite(size) or price <= 0 or size <= 0:
                continue
            numerator += price * size
            denominator += size
            points.append({"timestamp_ms": timestamp, "vwap": numerator / denominator})
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    return {
        "value": numerator / denominator if denominator else None,
        "points": points,
        "volume": denominator,
        "trades": len(points),
        "method": "live_trade_execution_price",
        "quality": "actual" if denominator else "unavailable",
        "note": "Exact execution VWAP over the latest 500 in-memory live executions; resets on service restart.",
    }


def trade_footprint(trades: Iterable[dict[str, Any]], tick_size: float) -> dict[str, Any]:
    """Aggregate actual aggressor-classified executions at price levels."""
    if not isfinite(float(tick_size)) or tick_size <= 0:
        raise ValueError("tick_size must be positive and finite")
    levels: dict[float, dict[str, float]] = defaultdict(lambda: {"buy": 0.0, "sell": 0.0})
    accepted = 0
    for trade in trades:
        try:
            price, size = float(trade["price"]), float(trade["size"])
            side = str(trade["side"]).lower()
            if not isfinite(price) or not isfinite(size) or price <= 0 or size <= 0:
                continue
            if side not in ("buy", "sell"):
                continue
            level = round(round(price / tick_size) * tick_size, 8)
            levels[level][side] += size
            accepted += 1
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    rows = []
    for price in sorted(levels):
        buy, sell = levels[price]["buy"], levels[price]["sell"]
        rows.append({"price": price, "buy_volume": buy, "sell_volume": sell,
                     "delta": buy - sell, "total_volume": buy + sell})
    return {"levels": rows, "trades": accepted,
            "quality": "actual" if accepted else "unavailable",
            "method": "aggressor_classified_trade_at_price",
            "note": "Actual aggressor-side executions from the latest 500 in-memory live trades; resets on service restart."}


def historical_heatmap(snapshots: Iterable[dict[str, Any]], max_age_ms: int,
                       now_ms: int) -> dict[str, Any]:
    """Validate and return timestamped L2 snapshots; never synthesize history."""
    rows = []
    for snapshot in snapshots:
        try:
            timestamp = int(snapshot["timestamp_ms"])
            bids, asks = snapshot["bids"], snapshot["asks"]
            if timestamp <= 0 or timestamp > now_ms or now_ms - timestamp > max_age_ms:
                continue
            if not isinstance(bids, list) or not isinstance(asks, list):
                continue
            rows.append({"timestamp_ms": timestamp, "bids": bids, "asks": asks})
        except (KeyError, TypeError, ValueError):
            continue
    rows.sort(key=lambda row: row["timestamp_ms"])
    return {"snapshots": rows, "count": len(rows),
            "quality": "actual" if len(rows) >= 2 else "unavailable",
            "method": "timestamped_l2_snapshots",
            "note": None if len(rows) >= 2 else
                    "Historical heatmap requires at least two fresh timestamped L2 snapshots."}


def trade_volume_profile(trades: Iterable[dict[str, Any]], tick_size: float) -> dict[str, Any]:
    """Build exact volume-at-execution-price profile from retained live trades."""
    if not isfinite(float(tick_size)) or tick_size <= 0:
        raise ValueError("tick_size must be positive and finite")
    bins: dict[float, float] = defaultdict(float)
    total = 0.0
    for trade in trades:
        try:
            price, size = float(trade["price"]), float(trade["size"])
            if not isfinite(price) or not isfinite(size) or price <= 0 or size <= 0:
                continue
            level = round(round(price / tick_size) * tick_size, 8)
            bins[level] += size
            total += size
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
    if not bins:
        return {"levels": [], "poc": None, "vah": None, "val": None,
                "hvn": [], "lvn": [], "total_volume": 0.0, "quality": "unavailable",
                "method": "live_trade_at_price"}
    ordered = sorted(bins.items())
    poc_index = max(range(len(ordered)), key=lambda index: ordered[index][1])
    target = total * 0.70
    left = right = poc_index
    accumulated = ordered[poc_index][1]
    while accumulated < target and (left > 0 or right < len(ordered) - 1):
        below = ordered[left - 1][1] if left > 0 else -1.0
        above = ordered[right + 1][1] if right < len(ordered) - 1 else -1.0
        if above >= below and right < len(ordered) - 1:
            right += 1
            accumulated += ordered[right][1]
        elif left > 0:
            left -= 1
            accumulated += ordered[left][1]
        else:
            break
    volumes = [volume for _, volume in ordered]
    mean_volume = sum(volumes) / len(volumes)
    hvn, lvn = [], []
    for index, (price, volume) in enumerate(ordered):
        prev = ordered[index - 1][1] if index else volume
        nxt = ordered[index + 1][1] if index + 1 < len(ordered) else volume
        if volume >= prev and volume >= nxt and volume > mean_volume * 1.5:
            hvn.append(price)
        if volume <= prev and volume <= nxt and volume < mean_volume * 0.5:
            lvn.append(price)
    return {
        "levels": [{"price": price, "volume": volume} for price, volume in ordered],
        "poc": ordered[poc_index][0], "vah": ordered[right][0], "val": ordered[left][0],
        "hvn": hvn, "lvn": lvn, "total_volume": total, "value_area_percent": 70,
        "quality": "actual", "method": "live_trade_at_price",
        "note": "Exact traded volume at each price over the latest 500 in-memory live executions; resets on service restart.",
    }


def candle_volume_profile(candles: Iterable[Any], tick_size: float) -> dict[str, Any]:
    """Approximate volume-at-price by distributing each candle over its range.

    This is explicitly an estimate. Exact volume profile requires executions
    classified at each traded price.
    """
    if not isfinite(float(tick_size)) or tick_size <= 0:
        raise ValueError("tick_size must be positive and finite")
    bins: dict[float, float] = defaultdict(float)
    total = 0.0
    for candle in candles:
        try:
            low, high, volume = float(candle.low), float(candle.high), float(candle.volume)
            if not all(isfinite(v) for v in (low, high, volume)) or low <= 0 or high < low or volume <= 0:
                continue
            first = round(round(low / tick_size) * tick_size, 8)
            last = round(round(high / tick_size) * tick_size, 8)
            raw_count = max(1, int(round((last - first) / tick_size)) + 1)
            # Preserve the entire candle range. Widen bins only when necessary
            # to bound memory for unusually wide candles.
            bin_step = tick_size if raw_count <= 500 else (last - first) / 499
            count = max(1, min(500, int(round((last - first) / bin_step)) + 1))
            share = volume / count
            for index in range(count):
                bins[round(first + index * bin_step, 8)] += share
            total += volume
        except (TypeError, ValueError, OverflowError):
            continue
    if not bins:
        return {"levels": [], "poc": None, "vah": None, "val": None,
                "total_volume": 0.0, "quality": "unavailable"}
    ordered = sorted(bins.items())
    poc = max(ordered, key=lambda item: item[1])[0]
    target = total * 0.70
    selected = {poc}
    accumulated = bins[poc]
    left = right = next(i for i, item in enumerate(ordered) if item[0] == poc)
    while accumulated < target and (left > 0 or right < len(ordered) - 1):
        below = ordered[left - 1][1] if left > 0 else -1
        above = ordered[right + 1][1] if right < len(ordered) - 1 else -1
        if above >= below and right < len(ordered) - 1:
            right += 1
            selected.add(ordered[right][0])
            accumulated += ordered[right][1]
        elif left > 0:
            left -= 1
            selected.add(ordered[left][0])
            accumulated += ordered[left][1]
        else:
            break
    volumes = [volume for _, volume in ordered]
    positive = [volume for volume in volumes if volume > 0]
    mean_volume = sum(positive) / len(positive) if positive else 0.0
    hvn = []
    lvn = []
    for index, (price, volume) in enumerate(ordered):
        left_volume = ordered[index - 1][1] if index > 0 else volume
        right_volume = ordered[index + 1][1] if index + 1 < len(ordered) else volume
        if volume >= left_volume and volume >= right_volume and volume > mean_volume * 1.5:
            hvn.append(price)
        if volume <= left_volume and volume <= right_volume and volume < mean_volume * 0.5:
            lvn.append(price)
    return {"levels": [{"price": p, "volume": v} for p, v in ordered],
            "poc": poc, "vah": max(selected), "val": min(selected),
            "hvn": hvn, "lvn": lvn,
            "total_volume": total, "value_area_percent": 70,
            "bin_size": bin_step if "bin_step" in locals() else tick_size,
            "quality": "estimated",
            "method": "uniform_candle_range_distribution",
            "note": "Estimated from OHLCV; exact profile requires trade-at-price volume."}
