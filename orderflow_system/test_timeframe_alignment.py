from types import SimpleNamespace

from orderflow_system.signals import timeframe_alignment as alignment


def _candles(direction: str, count: int = 1_600):
    start = 2_000_000_000
    values = []
    for index in range(count):
        close = 2_000.0 + index * 0.1 if direction == "buy" else 2_000.0 - index * 0.1
        values.append(SimpleNamespace(
            timestamp_ms=start + index * 60_000,
            close=close,
        ))
    now_ms = start + count * 60_000
    return values, now_ms


def test_two_aligned_timeframes_are_enough(monkeypatch):
    monkeypatch.setattr(
        alignment,
        "TIMEFRAMES",
        {
            "1d": (86_400_000, 100_000),
            "4h": (14_400_000, 100_000),
            "1h": (3_600_000, 60),
            "15m": (900_000, 15),
        },
    )
    candles, now_ms = _candles("buy")
    result = alignment.evaluate_timeframe_alignment(candles, now_ms=now_ms)

    assert result["direction"] == "buy"
    assert result["aligned_count"] == 2
    assert result["timeframes"]["1d"]["direction"] == "neutral"
    assert result["timeframes"]["4h"]["direction"] == "neutral"
    assert result["timeframes"]["1h"]["direction"] == "buy"
    assert result["timeframes"]["15m"]["direction"] == "buy"


def test_one_aligned_timeframe_is_not_enough(monkeypatch):
    monkeypatch.setattr(
        alignment,
        "TIMEFRAMES",
        {
            "1d": (86_400_000, 100_000),
            "4h": (14_400_000, 100_000),
            "1h": (3_600_000, 60),
            "15m": (900_000, 100_000),
        },
    )
    candles, now_ms = _candles("buy")
    result = alignment.evaluate_timeframe_alignment(candles, now_ms=now_ms)

    assert result["direction"] == "neutral"
    assert result["aligned_count"] == 0
