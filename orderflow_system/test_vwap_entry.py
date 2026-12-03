from orderflow_system.data.models import Candle, SignalType, Side, Signal
from orderflow_system.patterns.vwap_entry import detect_vwap_entry
from orderflow_system.signals.aggregator import SignalAggregator


def _candle(ts, open_, high, low, close, volume=100.0):
    return Candle(timestamp_ms=ts, open=open_, high=high, low=low, close=close,
                  volume=volume, buy_volume=volume * 0.55, sell_volume=volume * 0.45)


def test_upper_band_break_retest_rejection_creates_sell_signal():
    candles = [
        _candle(0, 101.1, 101.4, 100.9, 101.2),
        _candle(900_000, 101.0, 101.1, 100.5, 100.8),
        _candle(1_800_000, 100.8, 101.2, 100.6, 100.7),
        _candle(2_700_000, 101.0, 101.2, 100.4, 100.6),
    ]
    snapshot = {"vwap": 100.0, "bands": [{"k": 1.0, "upper": 101.0, "lower": 99.0}]}
    signal = detect_vwap_entry(candles, snapshot, tick_size=0.1)
    assert signal is not None
    assert signal.signal_type == SignalType.VWAP
    assert signal.direction == Side.SELL
    assert signal.details["setup"] == "UPPER_BAND_REJECTION_SELL"
    assert signal.strength >= 70


def test_delta_and_absorption_are_optional_vwap_confluences():
    candles = [
        _candle(0, 99.0, 99.4, 98.8, 99.1),
        _candle(900_000, 99.1, 100.2, 99.0, 100.1),
        _candle(1_800_000, 100.1, 100.3, 99.9, 100.05),
        _candle(2_700_000, 100.0, 100.4, 99.8, 100.3),
    ]
    snapshot = {"vwap": 100.0, "bands": [{"k": 1.0, "upper": 101.0, "lower": 99.0}]}
    signal = detect_vwap_entry(candles, snapshot, tick_size=0.1, absorption_confirmed=False)
    assert signal is not None
    assert signal.direction == Side.BUY
    assert signal.details["absorption_confluence"] is False


def test_vwap_signal_reaches_modflow_trade_state_machine_at_1_8r():
    candles = [_candle(i * 60_000, 100.0, 100.6, 99.8, 100.1) for i in range(14)]
    signal = Signal(
        timestamp_ms=1_000_000,
        signal_type=SignalType.VWAP,
        direction=Side.SELL,
        price_level=101.0,
        strength=70.0,
        details={"setup": "UPPER_BAND_REJECTION_SELL", "rejection_high": 101.5, "rejection_low": 100.5},
    )
    engine = SignalAggregator(min_composite_score=70.0)
    result = engine.process_signal(
        instrument="XAUUSDT", signal=signal, bias=None, current_price=100.8,
        recent_candles=candles, tick_size=0.1,
    )
    assert result is not None
    assert result.action == "enter"
    assert result.direction == Side.SELL
    assert abs(result.risk_reward - 1.8) < 1e-9
    assert engine.get_active_trade("XAUUSDT") is not None
