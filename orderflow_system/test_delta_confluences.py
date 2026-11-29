"""Unit tests for tick-derived delta aggregation and four confluence candidates."""
from __future__ import annotations

import pytest

from orderflow_system.analytics.delta_confluences import (
    DeltaBar, aggregate_source_tick_stream, aggregate_source_ticks, detect_delta_absorption_candidate,
    detect_delta_flip, detect_delta_surge, detect_delta_transition,
)
from orderflow_system.data.models import Side
from orderflow_system.data.source_store import SourceTick


def _tick(ts: int, price: float, size: float, side: Side, trade_id: str) -> SourceTick:
    return SourceTick("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                      ts, price, size, side, trade_id, data_origin="historical_archive")


def _bar(stamp: int, delta_pct: float, volume: float = 100.0,
         *, open_: float = 100.0, high: float = 101.0, low: float = 99.0,
         close: float = 100.5) -> DeltaBar:
    buy = volume * (1 + delta_pct) / 2
    sell = volume * (1 - delta_pct) / 2
    return DeltaBar("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                    stamp, open_, high, low, close, buy, sell, 20)


def test_aggregation_uses_classified_aggressor_side_and_utc_buckets():
    bars = aggregate_source_ticks([
        _tick(61_000, 2000.0, 2.0, Side.BUY, "b"),
        _tick(10_000, 1999.0, 1.0, Side.SELL, "s"),
        _tick(62_000, 2001.0, 3.0, Side.BUY, "b2"),
    ], timeframe_ms=60_000, end_ms=120_000)
    assert len(bars) == 2
    assert [bar.timestamp_ms for bar in bars] == [60_000, 120_000]
    assert [bar.start_timestamp_ms for bar in bars] == [0, 60_000]
    assert bars[0].sell_volume == 1.0 and bars[0].delta == -1.0
    assert bars[1].buy_volume == 5.0 and bars[1].delta_pct == 1.0


def test_offline_aggregation_omits_unclosed_final_bucket_without_end_bound():
    bars = aggregate_source_ticks([
        _tick(10_000, 2000.0, 1.0, Side.BUY, "1"),
        _tick(61_000, 2001.0, 1.0, Side.SELL, "2"),
    ], timeframe_ms=60_000)
    assert len(bars) == 1
    assert bars[0].timestamp_ms == 60_000


def test_aggregation_refuses_mixed_sources_and_proxy_classification():
    one = _tick(1, 2000.0, 1.0, Side.BUY, "1")
    other = SourceTick("hyperliquid:xyz:GOLD", "hyperliquid", "hip3", "XAUUSDT",
                       2, 2000.0, 1.0, Side.BUY, "2")
    with pytest.raises(ValueError, match="different sources"):
        aggregate_source_ticks([one, other])
    one.classification = "derived_candle_proxy"
    with pytest.raises(ValueError, match="not verified"):
        aggregate_source_ticks([one])


def test_persistence_detectors_reject_gaps_between_real_aggregated_bars():
    first = DeltaBar("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                     60_000, 100.0, 101.0, 99.0, 100.5, 60.0, 40.0, 20,
                     start_timestamp_ms=0)
    second = DeltaBar("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                      180_000, 100.0, 101.0, 99.0, 100.5, 60.0, 40.0, 20,
                      start_timestamp_ms=120_000)
    current = DeltaBar("binance:spot:aggTrades", "binance", "spot", "PAXGUSDT",
                       240_000, 100.5, 101.0, 99.0, 99.5, 40.0, 60.0, 20,
                       start_timestamp_ms=180_000)
    assert detect_delta_flip([first, second], current) is None


def test_delta_flip_requires_persistent_prior_pressure_and_price_confirmation():
    history = [_bar(0, 0.25), _bar(60_000, 0.22)]
    current = _bar(120_000, -0.30, open_=100.5, close=99.5)
    reading = detect_delta_flip(history, current)
    assert reading and reading.direction == "SELL"
    assert detect_delta_flip(history[:1], current) is None
    assert detect_delta_flip(history, _bar(120_000, -0.05, open_=100.5, close=99.5)) is None
    assert detect_delta_flip(history, _bar(120_000, -0.30)) is None


def test_confluences_reject_out_of_order_history_windows():
    flip_history = [_bar(60_000, 0.25), _bar(0, 0.22)]
    assert detect_delta_flip(
        flip_history, _bar(120_000, -0.30, open_=100.5, close=99.5)) is None

    transition_history = [_bar(0, 0.55), _bar(120_000, 0.35), _bar(60_000, 0.20)]
    assert detect_delta_transition(
        transition_history, _bar(180_000, -0.30, open_=100.5, close=99.5)) is None


def test_delta_surge_uses_prior_robust_distribution_and_volume():
    history = [_bar(i * 60_000, 0.02 + i * 0.002, 100.0) for i in range(12)]
    reading = detect_delta_surge(history, _bar(12 * 60_000, 0.65, 130.0))
    assert reading and reading.direction == "BUY"
    assert detect_delta_surge(history, _bar(12 * 60_000, 0.65, 50.0)) is None
    assert detect_delta_surge(history, _bar(12 * 60_000, 0.65, 130.0, open_=101.0, close=100.0)) is None
    mixed = [*history[:-1], _bar(11 * 60_000, -0.04)]
    assert detect_delta_surge(mixed, _bar(12 * 60_000, 0.65, 130.0)) is None


def test_delta_transition_requires_weakening_then_reversal():
    history = [_bar(0, 0.55), _bar(60_000, 0.35), _bar(120_000, 0.20)]
    reading = detect_delta_transition(history, _bar(180_000, -0.30, open_=100.5, close=99.5))
    assert reading and reading.direction == "SELL"
    assert detect_delta_transition([_bar(0, 0.2), _bar(60_000, 0.3), _bar(120_000, 0.1)],
                                   _bar(180_000, -0.3)) is None
    assert detect_delta_transition([_bar(0, 0.05), _bar(60_000, 0.03), _bar(120_000, 0.01)],
                                   _bar(180_000, -0.3, open_=100.5, close=99.5)) is None


def test_absorption_is_only_a_candidate_and_requires_volume_and_rejection():
    history = [_bar(i * 60_000, 0.05, 100.0) for i in range(8)]
    candidate = _bar(8 * 60_000, 0.45, 200.0,
                     open_=99.7, high=101.0, low=99.0, close=99.2)
    reading = detect_delta_absorption_candidate(history, candidate)
    assert reading and reading.direction == "SELL"
    assert reading.name == "delta_absorption_candidate"
    assert detect_delta_absorption_candidate(history, _bar(8 * 60_000, 0.45, 110.0)) is None



def test_streaming_aggregation_keeps_memory_bounded_and_emits_closed_bars():
    import asyncio

    async def source():
        yield _tick(10_000, 2000.0, 1.0, Side.BUY, "1")
        yield _tick(20_000, 1999.0, 2.0, Side.SELL, "2")
        yield _tick(61_000, 2001.0, 3.0, Side.BUY, "3")
        yield _tick(121_000, 2002.0, 1.0, Side.BUY, "4")

    async def run():
        return [bar async for bar in aggregate_source_tick_stream(source(), timeframe_ms=60_000)]

    bars = asyncio.run(run())
    assert len(bars) == 2
    assert [bar.timestamp_ms for bar in bars] == [60_000, 120_000]
    assert bars[0].buy_volume == 1.0 and bars[0].sell_volume == 2.0
    assert bars[1].buy_volume == 3.0 and bars[1].tick_count == 1
