"""Tests for the hosted Freyr/ModFlow service boundary."""
import hashlib
import hmac
import time
import uuid
from datetime import datetime, timezone
from enum import Enum

from orderflow_system.data.models import Signal, SignalType, Side, TradePhase, TradeState
from orderflow_system.config.settings import DataSource
from orderflow_system.main import _freyr_entry_session_open
from orderflow_system.signals.timeframe_alignment import evaluate_timeframe_alignment
from orderflow_system.signals.aggregator import AggregatedSignal
from orderflow_system.freyr_service import (
    FreyrEventStore,
    _json_value,
    _milestone_pips,
    choose_gold_data_source,
    _restore_trade,
    _verify_request,
    _signed_json_response,
    ANALYSIS_CANDLE_HISTORY,
    ANALYSIS_MIN_HISTORY,
    _parse_binance_analysis_klines,
    _parse_hyperliquid_analysis_candles,
    _news_analysis_candle_window,
)


def test_modflow_request_signature_accepts_valid_request(monkeypatch):
    secret = "test-shared-secret-that-is-at-least-32-bytes"
    monkeypatch.setenv("FREYR_MODFLOW_SHARED_SECRET", secret)
    timestamp = str(int(time.time()))
    nonce = str(uuid.uuid4())
    canonical = f"{timestamp}\n{nonce}\nGET\n/v1/signals\n".encode()
    signature = hmac.new(secret.encode(), canonical, hashlib.sha256).hexdigest()

    assert _verify_request("GET", "/v1/signals", timestamp, nonce, signature)
    assert not _verify_request("GET", "/v1/signals", timestamp, "not-a-uuid", signature)


def test_modflow_request_signature_rejects_expired_request(monkeypatch):
    monkeypatch.setenv("FREYR_MODFLOW_SHARED_SECRET", "test-shared-secret-that-is-at-least-32-bytes")
    timestamp = str(int(time.time()) - 120)
    nonce = str(uuid.uuid4())
    assert not _verify_request("GET", "/v1/signals", timestamp, nonce, "0" * 64)


def test_modflow_request_signature_rejects_wrong_signature(monkeypatch):
    monkeypatch.setenv("FREYR_MODFLOW_SHARED_SECRET", "test-shared-secret-that-is-at-least-32-bytes")
    timestamp = str(int(time.time()))
    nonce = str(uuid.uuid4())
    assert not _verify_request("GET", "/v1/signals", timestamp, nonce, "0" * 64)


def test_json_value_converts_enums():
    class Direction(Enum):
        BUY = "buy"

    assert _json_value({"direction": Direction.BUY}) == {"direction": "buy"}


def test_event_store_persists_modflow_events_and_trade_state(tmp_path):
    store_path = str(tmp_path / "events.sqlite3")
    store = FreyrEventStore(store_path)
    signal = Signal(
        timestamp_ms=1_800_000_000_000,
        signal_type=SignalType.ABSORPTION,
        direction=Side.BUY,
        price_level=4200.0,
        strength=90.0,
        details={"source": "test"},
    )
    trade = TradeState(
        instrument="XAUUSDT",
        direction=Side.BUY,
        phase=TradePhase.POSITION_OPEN,
        qualified_level=4198.0,
        entry_price=4200.0,
        stop_loss=4190.0,
        take_profit=4220.0,
        entry_time_ms=1_800_000_000_000,
        rr_ratio=2.0,
        absorption_signals=[signal],
    )
    aggregate = AggregatedSignal(
        timestamp_ms=1_800_000_000_000,
        symbol="XAUUSDT",
        direction=Side.BUY,
        composite_score=85.0,
        signals=[signal],
        action="enter",
        entry_price=4200.0,
        suggested_sl=4190.0,
        suggested_tp=4220.0,
        risk_reward=2.0,
        notes="test entry",
    )

    store.append("XAUUSDT", aggregate, trade)
    store.close()

    reopened = FreyrEventStore(store_path)
    events = reopened.latest_events()
    saved_trade = reopened.load_trade("XAUUSDT")
    reopened.close()

    assert len(events) == 1
    assert events[0]["entry_price"] == 4200.0
    assert events[0]["active_trade"]["entry_price"] == 4200.0
    assert saved_trade is not None
    restored = _restore_trade(saved_trade)
    assert restored.phase is TradePhase.POSITION_OPEN
    assert restored.entry_price == 4200.0
    assert restored.absorption_signals[0].signal_type is SignalType.ABSORPTION


def test_freyr_entry_session_uses_london_or_new_york_weekdays():
    london_session = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
    closed_session = datetime(2026, 1, 5, 23, 0, tzinfo=timezone.utc)
    saturday = datetime(2026, 1, 10, 12, 0, tzinfo=timezone.utc)

    assert _freyr_entry_session_open(london_session)
    assert not _freyr_entry_session_open(closed_session)
    assert not _freyr_entry_session_open(saturday)


def test_gold_milestones_are_directional_and_catch_up_in_fifty_pip_steps():
    assert _milestone_pips(4205.0, 4200.0, "buy") == 50
    assert _milestone_pips(4195.0, 4200.0, "sell") == 50
    assert _milestone_pips(4204.9, 4200.0, "buy") == 0
    assert _milestone_pips(4199.0, 4200.0, "buy") == 0
    reached = _milestone_pips(4212.0, 4200.0, "buy")
    assert reached == 100
    assert list(range(50 + 50, reached + 1, 50)) == [100]
    assert _milestone_pips(4215.0, 4200.0, "buy") == 150

def test_milestone_outbox_is_atomic_and_idempotent(tmp_path):
    store = FreyrEventStore(str(tmp_path / "milestones.sqlite3"))
    trade = TradeState(
        instrument="XAUUSDT",
        direction=Side.BUY,
        phase=TradePhase.POSITION_OPEN,
        entry_price=4200.0,
        stop_loss=4190.0,
        take_profit=4220.0,
        entry_time_ms=1_800_000_000_000,
        rr_ratio=2.0,
    )
    event = {
        "timestamp_ms": 1_800_000_000_100,
        "direction": "buy",
        "action": "milestone",
        "entry_price": 4200.0,
        "suggested_sl": 4190.0,
        "suggested_tp": 4220.0,
        "risk_reward": 2.0,
        "composite_score": 0.0,
        "notes": "+50 gold pips",
        "signals": [],
    }

    assert store.append_milestone(1_800_000_000_000, 50, "XAUUSDT", event, trade)
    assert not store.append_milestone(1_800_000_000_000, 20, "XAUUSDT", event, trade)
    assert store.last_milestone(1_800_000_000_000) == 50
    assert len(store.latest_events()) == 1
    store.close()


def test_nonce_claim_rejects_replay_and_expires_old_nonces(tmp_path):
    store = FreyrEventStore(str(tmp_path / "nonces.sqlite3"))
    nonce = str(uuid.uuid4())
    assert store.claim_nonce(nonce, now_seconds=1_000)
    assert not store.claim_nonce(nonce, now_seconds=1_001)
    assert store.claim_nonce(nonce, now_seconds=1_121)
    store.healthy = False
    assert store.claim_nonce(str(uuid.uuid4()), now_seconds=1_122)
    assert store.healthy is False
    store.close()


def test_modflow_response_binds_body_hash_to_request_nonce(monkeypatch):
    secret = "test-shared-secret-that-is-at-least-32-bytes"
    monkeypatch.setenv("FREYR_MODFLOW_SHARED_SECRET", secret)
    timestamp = str(int(time.time()))
    nonce = str(uuid.uuid4())
    response = _signed_json_response({"ok": True, "signals": []}, timestamp, nonce)
    body = response.body
    content_hash = hashlib.sha256(body).hexdigest()
    canonical = f"{timestamp}\n{nonce}\nGET\n/v1/signals\n{content_hash}\n".encode()
    expected = hmac.new(secret.encode(), canonical, hashlib.sha256).hexdigest()

    assert response.headers["x-modflow-timestamp"] == timestamp
    assert response.headers["x-modflow-nonce"] == nonce
    assert response.headers["x-modflow-content-sha256"] == content_hash
    assert hmac.compare_digest(response.headers["x-modflow-signature"], expected)


def test_binance_gold_is_primary_and_hyperliquid_is_fallback():
    assert choose_gold_data_source({"XAUUSDT": True}) is DataSource.BINANCE
    assert choose_gold_data_source({"XAUUSDT": False}) is DataSource.HYPERLIQUID
    assert choose_gold_data_source({}) is DataSource.HYPERLIQUID


def test_freyr_webhook_outbox_retries_until_events_are_marked_dispatched(tmp_path):
    store = FreyrEventStore(str(tmp_path / "webhook-outbox.sqlite3"))
    event = {
        "timestamp_ms": 1_800_000_000_000,
        "direction": "buy",
        "composite_score": 80.0,
        "action": "enter",
        "entry_price": 4200.0,
        "suggested_sl": 4190.0,
        "suggested_tp": 4220.0,
        "risk_reward": 2.0,
        "notes": "ModFlow entry",
        "signals": [],
    }

    store.append("XAUUSDT", event, None)
    pending_ids = store.pending_dispatches(1000)
    pending_events = store.pending_events(1000)
    assert len(pending_ids) == 1
    assert pending_events[0]["event_id"] == pending_ids[0]
    assert pending_events[0]["action"] == "enter"

    store.mark_dispatched(pending_ids)
    assert store.pending_dispatches(1000) == []
    assert store.pending_events(1000) == []
    store.close()


def test_analysis_market_data_response_is_bound_to_its_endpoint(monkeypatch):
    secret = "test-shared-secret-that-is-at-least-32-bytes"
    monkeypatch.setenv("FREYR_MODFLOW_SHARED_SECRET", secret)
    timestamp = str(int(time.time()))
    nonce = str(uuid.uuid4())
    path = "/v1/analysis/market-data"
    response = _signed_json_response({"ok": True, "candles": []}, timestamp, nonce, path=path)
    body_hash = hashlib.sha256(response.body).hexdigest()
    canonical = f"{timestamp}\n{nonce}\nGET\n{path}\n{body_hash}\n".encode()
    expected = hmac.new(secret.encode(), canonical, hashlib.sha256).hexdigest()

    assert hmac.compare_digest(response.headers["x-modflow-signature"], expected)
    assert response.headers["x-modflow-content-sha256"] == body_hash


def test_analysis_market_data_exposes_enough_history_for_four_hour_chart_reviews():
    assert ANALYSIS_CANDLE_HISTORY >= 30 * 4 * 60


def test_analysis_history_window_covers_four_hour_review():
    assert ANALYSIS_CANDLE_HISTORY >= ANALYSIS_MIN_HISTORY
    assert ANALYSIS_MIN_HISTORY >= 30 * 4 * 60


def test_news_analysis_market_data_window_is_bounded_ordered_and_deduplicated():
    from orderflow_system.data.models import Candle

    candles = [
        Candle(timestamp_ms=index * 60_000, open=2300.0, high=2302.0, low=2299.0,
               close=2301.0, volume=10.0, buy_volume=6.0, sell_volume=4.0)
        for index in range(1_850)
    ]
    candles.append(candles[-1])
    window = _news_analysis_candle_window(candles)

    assert len(window) == 1_800
    assert window[0].timestamp_ms == 50 * 60_000
    assert window[-1].timestamp_ms == 1_849 * 60_000


def test_binance_analysis_candles_preserve_aggressor_side_volume():
    candles = _parse_binance_analysis_klines([
        [60000, "2300", "2310", "2290", "2305", "10", 119999, "23000", 100, "6", "13800", "0"]
    ])
    assert len(candles) == 1
    assert candles[0].buy_volume == 6
    assert candles[0].sell_volume == 4


def test_hyperliquid_analysis_candles_do_not_fabricate_aggressor_volume():
    candles = _parse_hyperliquid_analysis_candles([
        {"t": 60000, "T": 119999, "s": "xyz:GOLD", "i": "1m", "o": "2300", "h": "2310",
         "l": "2290", "c": "2305", "v": "10", "n": 100}
    ])
    assert len(candles) == 1
    assert candles[0].volume == 10
    assert candles[0].buy_volume == 0
    assert candles[0].sell_volume == 0



def test_live_trade_freshness_does_not_depend_on_last_closed_candle():
    from types import SimpleNamespace
    from orderflow_system.freyr_service import _market_data_status

    now = 1_800_000_000_000
    pipeline = SimpleNamespace(
        _tick_count=4,
        _last_tick_timestamp_ms=now - 5_000,
        orderbook_tracker=SimpleNamespace(latest_snapshot=None),
    )
    engine = SimpleNamespace(
        pipelines={"XAUUSDT": pipeline},
        _last_candles={"XAUUSDT": None},
    )

    status = _market_data_status(engine, now_ms=now)
    assert status["trade_fresh"] is True
    assert status["tick_age_ms"] == 5_000
    assert status["last_candle_at"] is None
    assert status["orderbook_fresh"] is False


def test_stale_trade_data_blocks_readiness_even_if_old_candle_exists():
    from types import SimpleNamespace
    from orderflow_system.freyr_service import _market_data_status

    now = 1_800_000_000_000
    pipeline = SimpleNamespace(
        _tick_count=4,
        _last_tick_timestamp_ms=now - 181_000,
        orderbook_tracker=SimpleNamespace(latest_snapshot=None),
    )
    candle = SimpleNamespace(timestamp_ms=now - 1_000)
    engine = SimpleNamespace(
        pipelines={"XAUUSDT": pipeline},
        _last_candles={"XAUUSDT": candle},
    )

    status = _market_data_status(engine, now_ms=now)
    assert status["trade_fresh"] is False
    assert status["candle_age_ms"] == 1_000


def test_normal_mode_requires_binance_and_fresh_trade_and_book():
    from orderflow_system.freyr_service import _operating_mode

    healthy = {"trade_fresh": True, "orderbook_fresh": True}
    degraded = {"trade_fresh": True, "orderbook_fresh": False}
    assert _operating_mode(DataSource.BINANCE, healthy) == "normal"
    assert _operating_mode(DataSource.BINANCE, degraded) == "degraded"
    assert _operating_mode(DataSource.HYPERLIQUID, healthy) == "degraded"



def test_hosted_gold_entry_alignment_accepts_three_of_four_or_more():
    from types import SimpleNamespace

    minute_ms = 60_000
    day_ms = 86_400_000
    candles = [
        SimpleNamespace(timestamp_ms=index * minute_ms, close=2_300.0 + index * 0.001)
        for index in range(26 * 1_440)
    ]
    result = evaluate_timeframe_alignment(candles, now_ms=26 * day_ms)

    assert result["direction"] == "buy"
    assert result["aligned_count"] == 4
    assert set(result["timeframes"]) == {"1d", "4h", "1h", "15m"}
    assert all(item["bars"] >= 25 for item in result["timeframes"].values())


def test_hosted_gold_entry_alignment_fails_closed_with_insufficient_history():
    from types import SimpleNamespace

    candles = [
        SimpleNamespace(timestamp_ms=index * 60_000, close=2_300.0 + index * 0.01)
        for index in range(2 * 1_440)
    ]
    result = evaluate_timeframe_alignment(candles, now_ms=2 * 86_400_000)

    assert result["direction"] == "neutral"
    assert result["aligned_count"] == 0



def test_hosted_gold_entry_alignment_accepts_exactly_three_of_four_timeframes():
    from types import SimpleNamespace

    minute_ms = 60_000
    day_ms = 86_400_000
    candles = []
    for day in range(26):
        daily_base = 2_300.0 - 2.0 * day if day < 21 else 2_260.0 + 0.5 * (day - 21)
        for minute in range(1_440):
            close = daily_base + minute / 1_440
            candles.append(SimpleNamespace(
                timestamp_ms=(day * 1_440 + minute) * minute_ms,
                close=close,
            ))
    result = evaluate_timeframe_alignment(candles, now_ms=26 * day_ms)

    assert result["timeframes"]["1d"]["direction"] == "sell"
    assert all(result["timeframes"][frame]["direction"] == "buy" for frame in ("4h", "1h", "15m"))
    assert result["direction"] == "buy"
    assert result["aligned_count"] == 3
