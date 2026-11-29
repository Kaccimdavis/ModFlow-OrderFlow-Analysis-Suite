"""Tick-derived delta bars and conservative confluence candidates.

Only SourceTick rows classified as exchange_aggressor are accepted. Candle-derived estimates are
intentionally rejected. Absorption is labelled a candidate because aggressor prints alone cannot
prove passive liquidity replenishment or intent.
"""
from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass, field
from statistics import median
from typing import AsyncIterable, AsyncIterator, Iterable, Optional

from orderflow_system.data.source_store import SourceTick


@dataclass(frozen=True, slots=True)
class DeltaBar:
    """One closed UTC bucket; timestamp_ms is its exclusive close boundary."""

    source_id: str
    venue: str
    market: str
    instrument: str
    timestamp_ms: int
    open: float
    high: float
    low: float
    close: float
    buy_volume: float
    sell_volume: float
    tick_count: int
    price_delta: dict[float, float] = field(default_factory=dict)
    start_timestamp_ms: Optional[int] = None

    @property
    def delta(self) -> float:
        return self.buy_volume - self.sell_volume

    @property
    def total_volume(self) -> float:
        return self.buy_volume + self.sell_volume

    @property
    def delta_pct(self) -> float:
        return self.delta / self.total_volume if self.total_volume > 0 else 0.0

    @property
    def close_location(self) -> float:
        span = self.high - self.low
        return (self.close - self.low) / span if span > 0 else 0.5

    @property
    def body_ratio(self) -> float:
        span = self.high - self.low
        return abs(self.close - self.open) / span if span > 0 else 0.0


@dataclass(frozen=True, slots=True)
class DeltaConfluence:
    name: str
    direction: str
    timestamp_ms: int
    delta: float
    delta_pct: float
    total_volume: float
    evidence: dict[str, float | int | str]
    source_id: str = ""
    venue: str = ""
    market: str = ""
    instrument: str = ""


def aggregate_source_ticks(ticks: Iterable[SourceTick], timeframe_ms: int = 60_000,
                           *, end_ms: Optional[int] = None) -> list[DeltaBar]:
    """Aggregate UTC bars; omit the final bucket unless end_ms confirms it has closed."""
    if timeframe_ms <= 0:
        raise ValueError("timeframe_ms must be positive")
    def trade_order(tick: SourceTick) -> tuple[int, int, int | str]:
        try:
            return int(tick.timestamp_ms), 0, int(tick.trade_id)
        except (TypeError, ValueError):
            return int(tick.timestamp_ms), 1, str(tick.trade_id)

    ordered = sorted(ticks, key=trade_order)
    if not ordered:
        return []
    identity = (ordered[0].source_id, ordered[0].venue, ordered[0].market, ordered[0].instrument)
    grouped: dict[int, list[SourceTick]] = defaultdict(list)
    for tick in ordered:
        if (tick.source_id, tick.venue, tick.market, tick.instrument) != identity:
            raise ValueError("cannot aggregate ticks from different sources or instruments")
        if tick.classification != "exchange_aggressor":
            raise ValueError("tick is not verified exchange-aggressor classified data")
        if (tick.side.value not in ("buy", "sell") or not math.isfinite(tick.price)
                or not math.isfinite(tick.size) or tick.price <= 0 or tick.size <= 0):
            raise ValueError("invalid classified trade print")
        grouped[(int(tick.timestamp_ms) // timeframe_ms) * timeframe_ms].append(tick)

    bars = []
    stamps = sorted(grouped)
    for index, stamp in enumerate(stamps):
        is_closed = index < len(stamps) - 1 or (
            end_ms is not None and end_ms >= stamp + timeframe_ms)
        if not is_closed:
            continue
        rows = grouped[stamp]
        buy = sum(t.size for t in rows if t.side.value == "buy")
        sell = sum(t.size for t in rows if t.side.value == "sell")
        levels: dict[float, float] = defaultdict(float)
        for tick in rows:
            levels[float(tick.price)] += tick.size if tick.side.value == "buy" else -tick.size
        prices = [float(t.price) for t in rows]
        bars.append(DeltaBar(
            source_id=identity[0], venue=identity[1], market=identity[2], instrument=identity[3],
            timestamp_ms=stamp + timeframe_ms, open=prices[0], high=max(prices),
            low=min(prices), close=prices[-1], buy_volume=buy, sell_volume=sell,
            tick_count=len(rows), price_delta=dict(levels), start_timestamp_ms=stamp))
    return bars


def _same_stream(bars: Iterable[DeltaBar]) -> bool:
    identities = {(bar.source_id, bar.venue, bar.market, bar.instrument) for bar in bars}
    return len(identities) <= 1


def _chronological(bars: Iterable[DeltaBar]) -> bool:
    rows = list(bars)
    return all(left.timestamp_ms < right.timestamp_ms
               for left, right in zip(rows, rows[1:]))


def _contiguous(bars: Iterable[DeltaBar]) -> bool:
    rows = list(bars)
    return _chronological(rows) and all(
        left.start_timestamp_ms is None or right.start_timestamp_ms is None
        or left.timestamp_ms == right.start_timestamp_ms
        for left, right in zip(rows, rows[1:])
    )


def detect_delta_flip(history: list[DeltaBar], current: DeltaBar, *,
                      persistence_bars: int = 2,
                      min_delta_pct: float = 0.15) -> Optional[DeltaConfluence]:
    """Confirmed aggressor-pressure reversal after persistent prior-side delta."""
    prior = history[-persistence_bars:]
    if persistence_bars < 2 or len(prior) != persistence_bars:
        return None
    if not _same_stream([*prior, current]) or not _contiguous([*prior, current]):
        return None
    prior_sign = 1 if prior[0].delta_pct > 0 else -1 if prior[0].delta_pct < 0 else 0
    if not prior_sign or any(
        (1 if bar.delta_pct > 0 else -1 if bar.delta_pct < 0 else 0) != prior_sign
        or abs(bar.delta_pct) < min_delta_pct for bar in prior
    ):
        return None
    if current.delta_pct * prior_sign >= 0 or abs(current.delta_pct) < min_delta_pct:
        return None
    direction = "BUY" if current.delta_pct > 0 else "SELL"
    price_direction = "BUY" if current.close > current.open else (
        "SELL" if current.close < current.open else "")
    if price_direction != direction:
        return None
    return DeltaConfluence(
        "delta_flip", direction, current.timestamp_ms, current.delta, current.delta_pct,
        current.total_volume,
        {"prior_persistence_bars": persistence_bars,
         "prior_delta_pct": prior[-1].delta_pct,
         "current_delta_pct": current.delta_pct},
        current.source_id, current.venue, current.market, current.instrument)


def detect_delta_surge(history: list[DeltaBar], current: DeltaBar, *,
                       lookback: int = 20, persistence_bars: int = 3,
                       min_delta_pct: float = 0.15,
                       robust_z: float = 1.5, min_volume_multiple: float = 1.0
                       ) -> Optional[DeltaConfluence]:
    """Unusually strong normalized delta versus prior bars, with a volume floor."""
    prior = history[-lookback:]
    if not _same_stream([*prior, current]) or not _chronological([*prior, current]):
        return None
    if len(prior) < max(5, min(lookback, 10)):
        return None
    values = [abs(b.delta_pct) for b in prior if b.total_volume > 0]
    volumes = [b.total_volume for b in prior if b.total_volume > 0]
    if not values or not volumes:
        return None
    persistent = history[-persistence_bars:]
    if not _contiguous([*persistent, current]):
        return None
    current_sign = 1 if current.delta_pct > 0 else -1 if current.delta_pct < 0 else 0
    if (persistence_bars < 2 or len(persistent) != persistence_bars or not current_sign
            or any((1 if bar.delta_pct > 0 else -1 if bar.delta_pct < 0 else 0) != current_sign
                   for bar in persistent)):
        return None
    center = median(values)
    mad = median([abs(v - center) for v in values])
    scale = max(1.4826 * mad, 0.025)
    threshold = max(min_delta_pct, center + robust_z * scale)
    median_volume = median(volumes)
    if abs(current.delta_pct) < threshold or current.total_volume < median_volume * min_volume_multiple:
        return None
    direction = "BUY" if current.delta > 0 else "SELL"
    price_direction = "BUY" if current.close > current.open else (
        "SELL" if current.close < current.open else "")
    if price_direction != direction:
        return None
    return DeltaConfluence(
        "delta_surge", direction, current.timestamp_ms, current.delta, current.delta_pct,
        current.total_volume,
        {"normalized_delta_threshold": threshold,
         "persistence_bars": persistence_bars,
         "prior_abs_delta_median": center,
         "prior_volume_median": median_volume},
        current.source_id, current.venue, current.market, current.instrument)


def detect_delta_transition(history: list[DeltaBar], current: DeltaBar, *,
                            weakening_bars: int = 3,
                            min_prior_delta_pct: float = 0.10,
                            min_delta_pct: float = 0.15) -> Optional[DeltaConfluence]:
    """Three-or-more bars of weakening same-side pressure followed by a confirmed reversal."""
    prior = history[-weakening_bars:]
    if not _same_stream([*prior, current]) or not _contiguous([*prior, current]):
        return None
    if len(prior) != weakening_bars or current.delta_pct == 0:
        return None
    signs = [1 if b.delta_pct > 0 else -1 if b.delta_pct < 0 else 0 for b in prior]
    if not signs[0] or any(sign != signs[0] for sign in signs):
        return None
    magnitudes = [abs(b.delta_pct) for b in prior]
    if magnitudes[0] < min_prior_delta_pct:
        return None
    if not all(a > b for a, b in zip(magnitudes, magnitudes[1:])):
        return None
    if current.delta_pct * signs[0] >= 0 or abs(current.delta_pct) < min_delta_pct:
        return None
    direction = "BUY" if current.delta > 0 else "SELL"
    price_direction = "BUY" if current.close > current.open else (
        "SELL" if current.close < current.open else "")
    if price_direction != direction:
        return None
    return DeltaConfluence(
        "delta_transition", direction, current.timestamp_ms, current.delta, current.delta_pct,
        current.total_volume,
        {"weakening_bars": weakening_bars,
         "prior_delta_pct": magnitudes[-1],
         "reversal_delta_pct": current.delta_pct},
        current.source_id, current.venue, current.market, current.instrument)


def detect_delta_absorption_candidate(history: list[DeltaBar], current: DeltaBar, *,
                                      volume_multiple: float = 1.5,
                                      min_delta_pct: float = 0.20,
                                      max_body_ratio: float = 0.45,
                                      rejection_location: float = 0.35
                                      ) -> Optional[DeltaConfluence]:
    """High classified aggression with poor price progress/rejection; candidate, not proof."""
    prior = history[-20:]
    if not _same_stream([*prior, current]) or not _chronological([*prior, current]):
        return None
    volumes = [b.total_volume for b in prior if b.total_volume > 0]
    if len(volumes) < 5:
        return None
    median_volume = median(volumes)
    if current.total_volume < median_volume * volume_multiple:
        return None
    if abs(current.delta_pct) < min_delta_pct or current.body_ratio > max_body_ratio:
        return None
    if current.delta > 0 and current.close_location <= rejection_location:
        direction = "SELL"
    elif current.delta < 0 and current.close_location >= 1.0 - rejection_location:
        direction = "BUY"
    else:
        return None
    return DeltaConfluence(
        "delta_absorption_candidate", direction, current.timestamp_ms, current.delta,
        current.delta_pct, current.total_volume,
        {"volume_multiple": current.total_volume / median_volume,
         "body_ratio": current.body_ratio,
         "close_location": current.close_location,
         "interpretation": "aggressor pressure met limited progress/rejection"},
        current.source_id, current.venue, current.market, current.instrument)


async def aggregate_source_tick_stream(
    ticks: AsyncIterable[SourceTick], timeframe_ms: int = 60_000, *,
    end_ms: Optional[int] = None
) -> AsyncIterator[DeltaBar]:
    """Yield closed UTC bars only; flush the final bar only when end_ms proves closure."""
    if timeframe_ms <= 0:
        raise ValueError("timeframe_ms must be positive")
    identity: Optional[tuple[str, str, str, str]] = None
    bucket: Optional[int] = None
    opened = high = low = close = 0.0
    buy = sell = 0.0
    count = 0
    levels: dict[float, float] = defaultdict(float)
    last_timestamp = -1

    async for tick in ticks:
        tick_identity = (tick.source_id, tick.venue, tick.market, tick.instrument)
        if identity is None:
            identity = tick_identity
        elif tick_identity != identity:
            raise ValueError("cannot aggregate ticks from different sources or instruments")
        if tick.classification != "exchange_aggressor":
            raise ValueError("tick is not verified exchange-aggressor classified data")
        if (tick.side.value not in ("buy", "sell") or not math.isfinite(tick.price)
                or not math.isfinite(tick.size) or tick.price <= 0 or tick.size <= 0):
            raise ValueError("invalid classified trade print")
        if tick.timestamp_ms < last_timestamp:
            raise ValueError("source tick stream must be ordered by timestamp")
        last_timestamp = int(tick.timestamp_ms)
        next_bucket = (last_timestamp // timeframe_ms) * timeframe_ms

        if bucket is not None and next_bucket != bucket:
            yield DeltaBar(
                source_id=identity[0], venue=identity[1], market=identity[2], instrument=identity[3],
                timestamp_ms=bucket + timeframe_ms, open=opened, high=high, low=low, close=close,
                buy_volume=buy, sell_volume=sell, tick_count=count, price_delta=dict(levels),
                start_timestamp_ms=bucket)
            buy = sell = 0.0
            count = 0
            levels = defaultdict(float)
            bucket = None

        if bucket is None:
            bucket = next_bucket
            opened = high = low = close = float(tick.price)
        else:
            high = max(high, float(tick.price))
            low = min(low, float(tick.price))
            close = float(tick.price)

        if tick.side.value == "buy":
            buy += float(tick.size)
            levels[float(tick.price)] += float(tick.size)
        else:
            sell += float(tick.size)
            levels[float(tick.price)] -= float(tick.size)
        count += 1

    if (bucket is not None and identity is not None and end_ms is not None
            and end_ms >= bucket + timeframe_ms):
        yield DeltaBar(
            source_id=identity[0], venue=identity[1], market=identity[2], instrument=identity[3],
            timestamp_ms=bucket + timeframe_ms, open=opened, high=high, low=low, close=close,
            buy_volume=buy, sell_volume=sell, tick_count=count, price_delta=dict(levels),
            start_timestamp_ms=bucket)
