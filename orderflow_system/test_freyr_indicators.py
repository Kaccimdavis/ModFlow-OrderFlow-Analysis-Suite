from types import SimpleNamespace

import pytest

from orderflow_system.analytics.freyr_indicators import (
    candle_vwap, candle_volume_profile, historical_heatmap, trade_footprint,
    trade_vwap, trade_volume_profile,
)


def candle(ts, low, high, close, volume):
    return SimpleNamespace(timestamp_ms=ts, low=low, high=high, close=close, volume=volume)


def test_candle_vwap_is_volume_weighted_and_marked_estimated():
    result = candle_vwap([candle(1, 9, 12, 12, 2), candle(2, 18, 21, 21, 1)])
    expected = (((9 + 12 + 12) / 3) * 2 + ((18 + 21 + 21) / 3)) / 3
    assert result["value"] == pytest.approx(expected)
    assert result["quality"] == "estimated"
    assert result["method"] == "candle_typical_price"


def test_candle_vwap_empty_is_unavailable():
    assert candle_vwap([])["quality"] == "unavailable"


def test_trade_footprint_aggregates_real_aggressor_side_by_price():
    result = trade_footprint([
        {"price": 2000.01, "size": 2, "side": "buy"},
        {"price": 2000.02, "size": 1, "side": "sell"},
        {"price": 2000.01, "size": 3, "side": "sell"},
        {"price": 2000.01, "size": 50, "side": "unknown"},
    ], 0.1)
    assert result["quality"] == "actual"
    assert result["trades"] == 3
    assert result["levels"] == [
        {"price": 2000.0, "buy_volume": 2.0, "sell_volume": 4.0,
         "delta": -2.0, "total_volume": 6.0}
    ]


def test_heatmap_never_invents_history_from_one_snapshot():
    result = historical_heatmap([
        {"timestamp_ms": 9_950, "bids": [[1, 2]], "asks": [[2, 3]]}
    ], max_age_ms=1000, now_ms=10_000)
    assert result["count"] == 1
    assert result["quality"] == "unavailable"


def test_heatmap_requires_multiple_fresh_timestamped_snapshots():
    result = historical_heatmap([
        {"timestamp_ms": 9_000, "bids": [[1, 2]], "asks": [[2, 3]]},
        {"timestamp_ms": 9_950, "bids": [[1, 3]], "asks": [[2, 4]]},
        {"timestamp_ms": 1, "bids": [[1, 99]], "asks": [[2, 99]]},
    ], max_age_ms=2_000, now_ms=10_000)
    assert result["quality"] == "actual"
    assert result["count"] == 2


def test_candle_profile_returns_estimated_poc_and_value_area():
    result = candle_volume_profile([candle(1, 100, 100.2, 100.1, 10),
                                    candle(2, 100.1, 100.3, 100.2, 20)], 0.1)
    assert result["quality"] == "estimated"
    assert result["poc"] is not None
    assert result["val"] <= result["poc"] <= result["vah"]
    assert result["total_volume"] == pytest.approx(30)
    assert "hvn" in result and "lvn" in result
    assert max(level["price"] for level in result["levels"]) >= 100.3


@pytest.mark.parametrize("tick_size", [0, -1, float("nan")])
def test_indicators_reject_invalid_tick_size(tick_size):
    with pytest.raises(ValueError):
        trade_footprint([], tick_size)
    with pytest.raises(ValueError):
        candle_volume_profile([], tick_size)


def test_candle_profile_does_not_truncate_wide_candle_high():
    result = candle_volume_profile([candle(1, 100, 200, 150, 10)], 0.1)
    assert max(level["price"] for level in result["levels"]) == pytest.approx(200)
    assert result["bin_size"] > 0.1


def test_heatmap_rejects_future_dated_snapshots():
    result = historical_heatmap([
        {"timestamp_ms": 9_900, "bids": [[1, 2]], "asks": [[2, 3]]},
        {"timestamp_ms": 10_001, "bids": [[1, 99]], "asks": [[2, 99]]},
    ], max_age_ms=1_000, now_ms=10_000)
    assert result["count"] == 1
    assert result["quality"] == "unavailable"


def test_trade_vwap_uses_actual_execution_prices_and_sizes():
    result = trade_vwap([
        {"timestamp_ms": 1000, "price": 100.0, "size": 2.0},
        {"timestamp_ms": 2000, "price": 102.0, "size": 1.0},
    ])
    assert result["quality"] == "actual"
    assert result["value"] == pytest.approx(100.6666666667)
    assert result["trades"] == 2
    assert result["method"] == "live_trade_execution_price"


def test_trade_volume_profile_uses_actual_trade_at_price_and_calculates_nodes():
    result = trade_volume_profile([
        {"price": 100.01, "size": 10.0},
        {"price": 100.11, "size": 3.0},
        {"price": 100.21, "size": 1.0},
    ], 0.1)
    assert result["quality"] == "actual"
    assert result["method"] == "live_trade_at_price"
    assert result["poc"] == pytest.approx(100.0)
    assert result["val"] == pytest.approx(100.0)
    assert result["vah"] == pytest.approx(100.1)
    assert result["hvn"] == [100.0]
    assert result["lvn"] == [100.2]
    assert result["total_volume"] == pytest.approx(14.0)
