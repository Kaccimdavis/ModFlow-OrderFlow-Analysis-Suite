from orderflow_system.data.models import Candle, Signal, SignalType, Side
from orderflow_system.signals.aggregator import evaluate_level_confirmation
from orderflow_system.signals.profile_framing import LevelType, QualifiedLevel


def _level(direction=Side.BUY):
    return QualifiedLevel(
        price=100.0,
        level_type=LevelType.VAL if direction == Side.BUY else LevelType.VAH,
        direction=direction,
        strength=70.0,
    )


def _signal(direction=Side.BUY, signal_type=SignalType.VWAP, details=None):
    return Signal(
        timestamp_ms=1_000_000,
        signal_type=signal_type,
        direction=direction,
        price_level=100.0,
        strength=75.0,
        details=details or {},
    )


def _candle(close, volume=10.0):
    return Candle(
        timestamp_ms=1_000_000,
        open=close,
        high=close + 0.1,
        low=close - 0.1,
        close=close,
        volume=volume,
    )


def test_missing_completed_candles_waits():
    verdict, _ = evaluate_level_confirmation(_level(), _signal(), [])
    assert verdict == "WAIT"


def test_two_closes_below_support_veto_buy():
    verdict, reason = evaluate_level_confirmation(
        _level(Side.BUY), _signal(Side.BUY), [_candle(99.7), _candle(99.6)], 0.1
    )
    assert verdict == "VETO"
    assert "below support" in reason


def test_two_closes_above_resistance_veto_sell():
    verdict, reason = evaluate_level_confirmation(
        _level(Side.SELL), _signal(Side.SELL), [_candle(100.3), _candle(100.4)], 0.1
    )
    assert verdict == "VETO"
    assert "above resistance" in reason


def test_absorption_at_level_confirms():
    verdict, _ = evaluate_level_confirmation(
        _level(), _signal(signal_type=SignalType.ABSORPTION), [_candle(100.0)], 0.1
    )
    assert verdict == "GREEN"


def test_delta_flip_confluence_confirms():
    verdict, _ = evaluate_level_confirmation(
        _level(), _signal(details={"delta_flip_confluence": True}), [_candle(100.0)], 0.1
    )
    assert verdict == "GREEN"


def test_unconfirmed_vwap_waits():
    verdict, _ = evaluate_level_confirmation(
        _level(), _signal(), [_candle(100.0)], 0.1
    )
    assert verdict == "WAIT"
