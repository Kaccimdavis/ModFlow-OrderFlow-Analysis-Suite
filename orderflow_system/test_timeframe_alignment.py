from types import SimpleNamespace

from orderflow_system.signals import timeframe_alignment as alignment


def _candles(days: int = 30):
    start = 2_000_000_000
    values = []
    count = days * 1_440
    for index in range(count):
        values.append(SimpleNamespace(
            timestamp_ms=start + index * 60_000,
            close=2_000.0 + index * 0.001,
        ))
    return values, start + count * 60_000


def _ema_vote(monkeypatch, votes):
    calls = iter(votes)

    def fake_ema(values, period=20):
        vote = next(calls)
        result = [values[0]] * len(values)
        last = values[-1]
        if vote == "buy":
            result[-1] = last - 2.0
            result[-5] = last - 3.0
        elif vote == "sell":
            result[-1] = last + 2.0
            result[-5] = last + 3.0
        else:
            result[-1] = last
            result[-5] = last
        return result

    monkeypatch.setattr(alignment, "_ema", fake_ema)


def test_two_of_four_alignment_is_accepted(monkeypatch):
    candles, now_ms = _candles()
    _ema_vote(monkeypatch, ["buy", "buy", "neutral", "neutral"])

    result = alignment.evaluate_timeframe_alignment(candles, now_ms=now_ms)

    assert result["direction"] == "buy"
    assert result["aligned_count"] == 2


def test_one_of_four_alignment_is_not_enough(monkeypatch):
    candles, now_ms = _candles()
    _ema_vote(monkeypatch, ["buy", "neutral", "neutral", "neutral"])

    result = alignment.evaluate_timeframe_alignment(candles, now_ms=now_ms)

    assert result["direction"] == "neutral"
    assert result["aligned_count"] == 0


def test_insufficient_history_for_any_timeframe_fails_closed():
    candles, now_ms = _candles(days=2)
    result = alignment.evaluate_timeframe_alignment(candles, now_ms=now_ms)

    assert result["direction"] == "neutral"
    assert result["aligned_count"] == 0
