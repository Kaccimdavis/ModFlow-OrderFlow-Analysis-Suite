import tempfile
import time
from pathlib import Path

import pytest

from orderflow_system.data.models import Side, TradePhase, TradeState
from orderflow_system.freyr_service import FreyrEventStore, _reconcile_saved_trade_direction
from orderflow_system.signals.aggregator import AggregatedSignal


NOW_MS = int(time.time() * 1000)


def make_store():
    directory = tempfile.TemporaryDirectory()
    return directory, FreyrEventStore(str(Path(directory.name) / "events.sqlite3"))


def test_restart_repairs_saved_trade_side_from_valid_published_entry():
    saved = {
        "instrument": "XAUUSDT", "direction": "buy", "phase": "position_open",
        "entry_price": 2350.0, "entry_time_ms": 5000,
    }
    event = {
        "action": "enter", "direction": "sell", "entry_price": 2350.0,
        "suggested_sl": 2352.0, "suggested_tp": 2346.0,
        "active_trade": {"entry_time_ms": 5000},
    }
    repaired = _reconcile_saved_trade_direction(saved, [event])
    assert repaired["direction"] == "sell"
    assert saved["direction"] == "buy"


def test_restart_fails_closed_when_published_side_has_inverted_levels():
    saved = {
        "instrument": "XAUUSDT", "direction": "buy", "phase": "position_open",
        "entry_price": 2350.0, "entry_time_ms": 5000,
    }
    event = {
        "action": "enter", "direction": "sell", "entry_price": 2350.0,
        "suggested_sl": 2348.0, "suggested_tp": 2354.0,
        "active_trade": {"entry_time_ms": 5000},
    }
    with pytest.raises(RuntimeError, match="conflict"):
        _reconcile_saved_trade_direction(saved, [event])


def test_informational_alert_never_enters_trade_feed_or_overwrites_trade_state():
    directory, store = make_store()
    try:
        active = TradeState(
            instrument="XAUUSDT", direction=Side.BUY,
            phase=TradePhase.POSITION_OPEN, entry_price=2350.0,
            stop_loss=2348.0, take_profit=2354.0,
        )
        alert = AggregatedSignal(
            timestamp_ms=NOW_MS + 1000, symbol="XAUUSDT", direction=Side.SELL,
            action="exit_warning", notes="Opposing order-flow warning",
        )
        store.append("XAUUSDT", alert, active)
        assert store.latest_events() == []
        alerts = store.latest_alerts()
        assert len(alerts) == 1
        assert alerts[0]["action"] == "exit_warning"
        assert store.load_trade("XAUUSDT") is None
    finally:
        store.close()
        directory.cleanup()


def test_entry_direction_must_match_trade_state():
    directory, store = make_store()
    try:
        trade = TradeState(
            instrument="XAUUSDT", direction=Side.BUY,
            phase=TradePhase.POSITION_OPEN, entry_price=2350.0,
            stop_loss=2348.0, take_profit=2354.0,
        )
        aggregate = AggregatedSignal(
            timestamp_ms=NOW_MS + 2000, symbol="XAUUSDT", direction=Side.SELL,
            action="enter", entry_price=2350.0, suggested_sl=2352.0,
            suggested_tp=2346.0,
        )
        with pytest.raises(ValueError, match="direction"):
            store.append("XAUUSDT", aggregate, trade)
        assert store.latest_events() == []
        assert store.load_trade("XAUUSDT") is None
    finally:
        store.close()
        directory.cleanup()


def test_entry_price_geometry_is_validated_for_sell():
    directory, store = make_store()
    try:
        trade = TradeState(
            instrument="XAUUSDT", direction=Side.SELL,
            phase=TradePhase.POSITION_OPEN, entry_price=2350.0,
            stop_loss=2352.0, take_profit=2346.0,
        )
        aggregate = AggregatedSignal(
            timestamp_ms=NOW_MS + 3000, symbol="XAUUSDT", direction=Side.SELL,
            action="enter", entry_price=2350.0, suggested_sl=2348.0,
            suggested_tp=2354.0,
        )
        with pytest.raises(ValueError, match="geometry"):
            store.append("XAUUSDT", aggregate, trade)
        assert store.latest_events() == []
    finally:
        store.close()
        directory.cleanup()


def test_exit_event_is_kept_in_trade_lifecycle_feed():
    directory, store = make_store()
    try:
        trade = TradeState(
            instrument="XAUUSDT", direction=Side.SELL,
            phase=TradePhase.CLOSED, entry_price=2350.0,
            stop_loss=2352.0, take_profit=2346.0,
            notes="TAKE_PROFIT_HIT: target reached",
        )
        aggregate = AggregatedSignal(
            timestamp_ms=NOW_MS + 3500, symbol="XAUUSDT", direction=Side.SELL,
            action="exit", entry_price=2350.0, suggested_sl=2352.0,
            suggested_tp=2346.0, risk_reward=2.0,
            observed_price=2346.0, notes="TAKE_PROFIT_HIT: target reached",
        )
        store.append("XAUUSDT", aggregate, trade)
        assert store.latest_events()[-1]["action"] == "exit"
        assert store.load_trade("XAUUSDT")["phase"] == "closed"
    finally:
        store.close()
        directory.cleanup()


def test_valid_sell_entry_persists_consistent_trade_direction():
    directory, store = make_store()
    try:
        trade = TradeState(
            instrument="XAUUSDT", direction=Side.SELL,
            phase=TradePhase.POSITION_OPEN, entry_price=2350.0,
            stop_loss=2352.0, take_profit=2346.0,
        )
        aggregate = AggregatedSignal(
            timestamp_ms=NOW_MS + 4000, symbol="XAUUSDT", direction=Side.SELL,
            action="enter", entry_price=2350.0, suggested_sl=2352.0,
            suggested_tp=2346.0, risk_reward=2.0,
        )
        store.append("XAUUSDT", aggregate, trade)
        assert store.latest_events()[-1]["direction"] == "sell"
        assert store.load_trade("XAUUSDT")["direction"] == "sell"
    finally:
        store.close()
        directory.cleanup()
