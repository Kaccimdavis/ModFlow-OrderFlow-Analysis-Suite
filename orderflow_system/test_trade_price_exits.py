"""ModFlow owns tick-level stop-loss and take-profit lifecycle decisions."""

from orderflow_system.data.models import Side, Signal, SignalType, TradePhase, TradeState
from orderflow_system.signals.aggregator import SignalAggregator


def _engine_with_trade(direction: Side, phase: TradePhase = TradePhase.POSITION_OPEN):
    engine = SignalAggregator()
    trade = TradeState(
        instrument="XAUUSDT",
        direction=direction,
        phase=phase,
        entry_price=100.0,
        stop_loss=95.0 if direction == Side.BUY else 105.0,
        take_profit=110.0 if direction == Side.BUY else 90.0,
        entry_time_ms=1_800_000_000_000,
        rr_ratio=2.0,
    )
    engine._active_trades["XAUUSDT"] = trade
    return engine, trade


def test_buy_take_profit_is_closed_by_modflow():
    engine, trade = _engine_with_trade(Side.BUY)
    event = engine.check_price_exit("XAUUSDT", 110.1, now_ms=1_800_000_001_000)
    assert event is not None
    assert event.action == "exit"
    assert event.observed_price == 110.1
    assert event.notes.startswith("TAKE_PROFIT_HIT")
    assert trade.phase is TradePhase.CLOSED
    assert trade.pnl_ticks > 0
    assert engine.check_price_exit("XAUUSDT", 111.0) is None


def test_buy_initial_stop_is_closed_by_modflow():
    engine, trade = _engine_with_trade(Side.BUY)
    event = engine.check_price_exit("XAUUSDT", 94.9, now_ms=1_800_000_001_000)
    assert event is not None
    assert event.action == "exit"
    assert event.notes.startswith("STOP_LOSS_HIT")
    assert trade.phase is TradePhase.CLOSED
    assert trade.pnl_ticks < 0


def test_sell_take_profit_is_closed_by_modflow():
    engine, trade = _engine_with_trade(Side.SELL)
    event = engine.check_price_exit("XAUUSDT", 89.9, now_ms=1_800_000_001_000)
    assert event is not None
    assert event.action == "exit"
    assert event.notes.startswith("TAKE_PROFIT_HIT")
    assert trade.phase is TradePhase.CLOSED
    assert trade.pnl_ticks > 0


def test_sell_initial_stop_is_closed_by_modflow():
    engine, trade = _engine_with_trade(Side.SELL)
    event = engine.check_price_exit("XAUUSDT", 105.1, now_ms=1_800_000_001_000)
    assert event is not None
    assert event.action == "exit"
    assert event.notes.startswith("STOP_LOSS_HIT")
    assert trade.phase is TradePhase.CLOSED
    assert trade.pnl_ticks < 0


def test_break_even_and_trailing_stops_are_not_misreported_as_initial_losses():
    engine, trade = _engine_with_trade(Side.BUY, TradePhase.TRAILING)
    trade.stop_loss = 102.0
    event = engine.check_price_exit("XAUUSDT", 101.9, now_ms=1_800_000_001_000)
    assert event is not None
    assert event.action == "exit"
    assert event.notes.startswith("MANAGED_STOP_HIT")
    assert trade.phase is TradePhase.CLOSED
    assert trade.pnl_ticks > 0



def test_strong_opposing_confluence_warns_without_closing_published_trade():
    for signal_type in (SignalType.EXHAUSTION, SignalType.DIVERGENCE):
        for strength in (70.0, 85.0, 100.0):
            engine, trade = _engine_with_trade(Side.BUY)
            original_stop = trade.stop_loss
            original_target = trade.take_profit
            opposing = Signal(
                timestamp_ms=1_800_000_001_000,
                signal_type=signal_type,
                direction=Side.SELL,
                price_level=99.0,
                strength=strength,
            )

            event = engine._handle_exit_warning(
                "XAUUSDT", opposing, trade, now_ms=1_800_000_001_000
            )

            assert event is not None
            assert event.action == "exit_warning"
            assert trade.phase is TradePhase.POSITION_OPEN
            assert trade.stop_loss == original_stop
            assert trade.take_profit == original_target

    # The actual stop still closes the trade through the price-based exit path.
    engine, trade = _engine_with_trade(Side.BUY)
    warning = Signal(
        timestamp_ms=1_800_000_001_000,
        signal_type=SignalType.DIVERGENCE,
        direction=Side.SELL,
        price_level=99.0,
        strength=95.0,
    )
    engine._handle_exit_warning("XAUUSDT", warning, trade, now_ms=1_800_000_001_000)
    outcome = engine.check_price_exit("XAUUSDT", 94.9, now_ms=1_800_000_002_000)
    assert outcome is not None and outcome.notes.startswith("STOP_LOSS_HIT")
    assert trade.phase is TradePhase.CLOSED


def test_no_exit_inside_range_or_before_position_is_open():
    engine, trade = _engine_with_trade(Side.BUY)
    assert engine.check_price_exit("XAUUSDT", 100.0) is None
    trade.phase = TradePhase.WATCHING
    assert engine.check_price_exit("XAUUSDT", 120.0) is None


def test_invalid_prices_never_close_a_trade():
    engine, trade = _engine_with_trade(Side.BUY)
    assert engine.check_price_exit("XAUUSDT", float("nan")) is None
    assert engine.check_price_exit("XAUUSDT", 0.0) is None
    assert trade.phase is TradePhase.POSITION_OPEN


def test_invalid_stop_or_target_levels_never_close_a_trade():
    engine, trade = _engine_with_trade(Side.BUY)
    trade.stop_loss = 0.0
    assert engine.check_price_exit("XAUUSDT", 120.0) is None
    assert trade.phase is TradePhase.POSITION_OPEN


def test_invalid_entry_and_risk_metadata_never_close_a_trade():
    engine, trade = _engine_with_trade(Side.BUY)
    trade.entry_price = 0.0
    assert engine.check_price_exit("XAUUSDT", 120.0) is None
    trade.entry_price = 100.0
    trade.rr_ratio = float("nan")
    assert engine.check_price_exit("XAUUSDT", 120.0) is None
    assert trade.phase is TradePhase.POSITION_OPEN


def test_malformed_trade_levels_fail_closed_without_raising():
    engine, trade = _engine_with_trade(Side.BUY)
    trade.stop_loss = None
    assert engine.check_price_exit("XAUUSDT", 120.0) is None
    trade.stop_loss = 95.0
    trade.direction = "unknown"
    assert engine.check_price_exit("XAUUSDT", 120.0) is None
    assert trade.phase is TradePhase.POSITION_OPEN
