import unittest

from orderflow_system.config.settings import BiasDirection
from orderflow_system.data.models import Candle, Side, Signal, SignalType, TradePhase, TradeState
from orderflow_system.signals.aggregator import SignalAggregator
from orderflow_system.signals.profile_framing import DailyBias, LevelType, QualifiedLevel


class FreyrTradeLevelTests(unittest.TestCase):
    def setUp(self):
        self.engine = SignalAggregator()
        self.buy_level = QualifiedLevel(
            price=2351.5, level_type=LevelType.VAL, direction=Side.BUY, strength=80
        )
        self.sell_level = QualifiedLevel(
            price=2352.5, level_type=LevelType.VAH, direction=Side.SELL, strength=80
        )

    @staticmethod
    def candles(low, high, close):
        return [
            Candle(
                timestamp_ms=index * 60_000,
                open=close,
                high=high,
                low=low,
                close=close,
                volume=100,
            )
            for index in range(20)
        ]

    def test_buy_levels_use_structure_and_reward_target(self):
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            poc=2355.0, vah=2360.0, val=2350.0,
            qualified_levels=[self.buy_level],
        )
        levels = self.engine._compute_sl_tp(
            Side.BUY, self.buy_level, bias, 2352.0,
            self.candles(2351.0, 2352.0, 2351.5), 0.01,
        )
        self.assertIsNotNone(levels)
        stop, target = levels
        self.assertLess(stop, 2352.0)
        self.assertGreater(target, 2352.0)
        self.assertGreaterEqual((target - 2352.0) / (2352.0 - stop), 2.0)

    def test_sell_levels_use_structure_and_reward_target(self):
        bias = DailyBias(
            date="test", direction=BiasDirection.SHORT, confidence=80,
            poc=2349.0, vah=2360.0, val=2344.0,
            qualified_levels=[self.sell_level],
        )
        levels = self.engine._compute_sl_tp(
            Side.SELL, self.sell_level, bias, 2352.0,
            self.candles(2352.0, 2353.0, 2352.5), 0.01,
        )
        self.assertIsNotNone(levels)
        stop, target = levels
        self.assertGreater(stop, 2352.0)
        self.assertLess(target, 2352.0)
        self.assertGreaterEqual((2352.0 - target) / (stop - 2352.0), 2.0)

    def test_rejects_target_that_is_already_behind_entry(self):
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            poc=2355.0, vah=2360.0, val=2350.0,
            qualified_levels=[self.buy_level],
        )
        levels = self.engine._compute_sl_tp(
            Side.BUY, self.buy_level, bias, 2361.0,
            self.candles(2359.5, 2361.0, 2360.5), 0.01,
        )
        self.assertIsNone(levels)

    def test_hosted_minimum_rr_rejects_targets_below_1_8(self):
        engine = SignalAggregator(min_rr_ratio=1.8)
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            poc=2353.0, vah=2354.0, val=2350.0,
            qualified_levels=[self.buy_level],
        )
        levels = engine._compute_sl_tp(
            Side.BUY, self.buy_level, bias, 2352.0,
            self.candles(2351.0, 2352.0, 2351.5), 0.01,
        )
        self.assertIsNone(levels, "a 1.67R target must fail the 1.8R minimum")

    def test_tick_rounding_cannot_reduce_published_rr_below_minimum(self):
        engine = SignalAggregator(min_rr_ratio=1.8)
        level = QualifiedLevel(
            price=2351.12, level_type=LevelType.VAL, direction=Side.BUY, strength=80
        )
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            poc=2353.0, vah=2353.94, val=2350.0,
            qualified_levels=[level],
        )
        candles = [
            Candle(
                timestamp_ms=index * 60_000,
                open=2352.0, high=2352.2, low=2351.8,
                close=2352.0, volume=100,
            )
            for index in range(20)
        ]
        levels = engine._compute_sl_tp(
            Side.BUY, level, bias, 2352.04, candles, 0.1,
        )
        self.assertIsNone(levels, "tick-rounded levels below 1.8R must be rejected")

    def test_normal_absorption_score_rejection_is_counted(self):
        engine = SignalAggregator(min_composite_score=60)
        level = QualifiedLevel(
            price=2351.5, level_type=LevelType.VAL, direction=Side.BUY, strength=20
        )
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=20,
            poc=2355.0, vah=2360.0, val=2350.0,
            qualified_levels=[level],
        )
        signal = Signal(
            timestamp_ms=10, signal_type=SignalType.ABSORPTION,
            direction=Side.BUY, price_level=level.price, strength=20,
            details={"delta_flip_confluence": True},
        )
        result = engine.process_signal(
            "XAUUSDT", signal, bias, 2351.5,
            self.candles(2351.0, 2352.0, 2351.5), 0.01,
        )
        self.assertIsNone(result)
        self.assertEqual(engine.diagnostics_snapshot()["decision_counts"]["score_below_threshold"], 1)

    def test_signal_diagnostics_count_rejections(self):
        engine = SignalAggregator(min_rr_ratio=1.8)
        engine.record_decision("score_below_threshold", "XAUUSDT", score=52.0, required=55.0)
        snapshot = engine.diagnostics_snapshot()
        self.assertEqual(snapshot["decision_counts"]["score_below_threshold"], 1)
        self.assertEqual(snapshot["last_decision"]["reason"], "score_below_threshold")
        self.assertEqual(snapshot["thresholds"]["min_rr_ratio"], 1.8)

    def test_sweep_alert_does_not_block_follow_up_absorption_entry(self):
        engine = SignalAggregator(signal_cooldown_seconds=600)
        watching = TradeState(
            instrument="XAUUSDT", direction=Side.BUY,
            phase=TradePhase.WATCHING, qualified_level=self.buy_level.price,
        )
        engine._active_trades["XAUUSDT"] = watching
        sweep = Signal(
            timestamp_ms=1, signal_type=SignalType.SWEEP,
            direction=Side.BUY, price_level=self.buy_level.price, strength=80,
        )
        alert = engine.process_signal("XAUUSDT", sweep, None, 2352.0, [], 0.01)
        self.assertEqual(alert.action, "alert_only")
        self.assertNotIn("XAUUSDT", engine._last_signal_time)

        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            poc=2355.0, vah=2360.0, val=2350.0,
            qualified_levels=[self.buy_level],
        )
        absorption = Signal(
            timestamp_ms=2, signal_type=SignalType.ABSORPTION,
            direction=Side.BUY, price_level=self.buy_level.price, strength=100,
            details={"delta_flip_confluence": True},
        )
        entry = engine.process_signal(
            "XAUUSDT", absorption, bias, 2352.0,
            self.candles(2351.0, 2352.0, 2351.5), 0.01,
        )
        self.assertIsNotNone(entry)
        self.assertEqual(entry.action, "enter")

    def test_entry_cooldown_does_not_block_break_even_management(self):
        engine = SignalAggregator(signal_cooldown_seconds=600)
        trade = TradeState(
            instrument="XAUUSDT", direction=Side.BUY,
            phase=TradePhase.POSITION_OPEN, entry_price=2352.0,
            stop_loss=2350.0, take_profit=2356.0, break_even_price=2352.0,
        )
        engine._active_trades["XAUUSDT"] = trade
        engine._last_signal_time["XAUUSDT"] = int(__import__("time").time() * 1000)
        initiative = Signal(
            timestamp_ms=3, signal_type=SignalType.INITIATIVE,
            direction=Side.BUY, price_level=2353.0, strength=80,
        )
        result = engine.process_signal("XAUUSDT", initiative, None, 2353.0, [], 0.01)
        self.assertIsNotNone(result)
        self.assertEqual(result.action, "break_even")
        self.assertEqual(trade.phase, TradePhase.BREAK_EVEN)

    def test_rejects_insufficient_candle_history(self):
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            poc=2355.0, vah=2360.0, val=2350.0,
            qualified_levels=[self.buy_level],
        )
        levels = self.engine._compute_sl_tp(
            Side.BUY, self.buy_level, bias, 2352.0,
            self.candles(2351.0, 2352.0, 2351.5)[:5], 0.01,
        )
        self.assertIsNone(levels)




    def test_vwap_entry_requires_a_prequalified_location(self):
        bias = DailyBias(date="test", direction=BiasDirection.LONG, confidence=80)
        signal = Signal(
            timestamp_ms=10, signal_type=SignalType.VWAP,
            direction=Side.BUY, price_level=2352.0, strength=90,
            details={"rejection_low": 2351.0, "rejection_high": 2352.2, "delta_flip_confluence": True},
        )
        result = self.engine.process_signal(
            "XAUUSDT", signal, bias, 2352.0,
            self.candles(2351.0, 2352.2, 2352.0), 0.01,
        )
        self.assertIsNone(result)
        self.assertEqual(
            self.engine.diagnostics_snapshot()["decision_counts"]["vwap_missing_profile_levels"], 1
        )

    def test_vwap_entry_requires_nearby_level_and_matching_direction(self):
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            qualified_levels=[self.sell_level],
        )
        signal = Signal(
            timestamp_ms=11, signal_type=SignalType.VWAP,
            direction=Side.BUY, price_level=2352.5, strength=90,
            details={"rejection_low": 2351.0, "rejection_high": 2352.2, "delta_flip_confluence": True},
        )
        result = self.engine.process_signal(
            "XAUUSDT", signal, bias, 2352.5,
            self.candles(2351.0, 2352.2, 2352.0), 0.01,
        )
        self.assertIsNone(result)
        self.assertEqual(
            self.engine.diagnostics_snapshot()["decision_counts"]["vwap_no_matching_direction_level"], 1
        )




    def test_vwap_entry_at_matching_qualified_level_is_green(self):
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            qualified_levels=[self.buy_level],
        )
        signal = Signal(
            timestamp_ms=12, signal_type=SignalType.VWAP,
            direction=Side.BUY, price_level=2352.0, strength=90,
            details={"rejection_low": 2351.0, "rejection_high": 2352.2, "delta_flip_confluence": True},
        )
        result = self.engine.process_signal(
            "XAUUSDT", signal, bias, 2352.0,
            self.candles(2351.0, 2352.2, 2352.0), 0.01,
        )
        self.assertIsNotNone(result)
        self.assertEqual(result.action, "enter")
        self.assertEqual(signal.details["location_status"], "GREEN")
        self.assertEqual(signal.details["location_level_type"], "val")




    def test_vwap_without_delta_flip_or_absorption_remains_amber(self):
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            qualified_levels=[self.buy_level],
        )
        signal = Signal(
            timestamp_ms=13, signal_type=SignalType.VWAP,
            direction=Side.BUY, price_level=2352.0, strength=90,
            details={"rejection_low": 2351.0, "rejection_high": 2352.2},
        )
        result = self.engine.process_signal(
            "XAUUSDT", signal, bias, 2352.0,
            self.candles(2351.0, 2352.2, 2352.0), 0.01,
        )
        self.assertIsNone(result)
        self.assertEqual(
            self.engine.diagnostics_snapshot()["decision_counts"]["vwap_flow_unconfirmed"], 1
        )



    def test_same_price_watcher_refreshes_stale_direction(self):
        engine = SignalAggregator()
        opposite = QualifiedLevel(
            price=self.buy_level.price, level_type=self.buy_level.level_type,
            direction=Side.SELL, strength=90,
        )
        engine.set_watching("XAUUSDT", self.buy_level, Side.BUY)
        watcher = engine.get_active_trade("XAUUSDT")
        self.assertEqual(watcher.direction, Side.BUY)
        engine.set_watching("XAUUSDT", opposite, Side.SELL)
        self.assertEqual(engine._watched_levels["XAUUSDT"][0].direction, Side.SELL)
        self.assertEqual(watcher.direction, Side.SELL)

    def test_watched_trade_direction_is_reconciled_to_matching_confirmed_level(self):
        engine = SignalAggregator(min_composite_score=50, min_rr_ratio=1.8)
        watcher = TradeState(
            instrument="XAUUSDT", direction=Side.BUY,
            phase=TradePhase.WATCHING, qualified_level=self.buy_level.price,
        )
        engine._active_trades["XAUUSDT"] = watcher
        engine._watched_levels["XAUUSDT"] = [self.sell_level]
        bias = DailyBias(
            date="test", direction=BiasDirection.SHORT, confidence=80,
            poc=2348.0, vah=2360.0, val=2340.0,
            qualified_levels=[self.sell_level],
        )
        signal = Signal(
            timestamp_ms=20, signal_type=SignalType.ABSORPTION,
            direction=Side.SELL, price_level=self.sell_level.price, strength=100,
            details={"delta_flip_confluence": True},
        )
        result = engine.process_signal(
            "XAUUSDT", signal, bias, 2352.0,
            self.candles(2351.0, 2353.0, 2352.0), 0.01,
        )
        self.assertIsNotNone(result)
        self.assertEqual(result.direction, Side.SELL)
        self.assertEqual(watcher.direction, Side.SELL)
        self.assertEqual(watcher.direction, result.direction)
        self.assertGreater(result.suggested_sl, result.entry_price)
        self.assertLess(result.suggested_tp, result.entry_price)

    def test_absorption_without_delta_flip_is_not_published(self):
        engine = SignalAggregator(min_composite_score=50)
        bias = DailyBias(
            date="test", direction=BiasDirection.LONG, confidence=80,
            poc=2355.0, vah=2360.0, val=2350.0,
            qualified_levels=[self.buy_level],
        )
        signal = Signal(
            timestamp_ms=21, signal_type=SignalType.ABSORPTION,
            direction=Side.BUY, price_level=self.buy_level.price, strength=100,
        )
        result = engine.process_signal(
            "XAUUSDT", signal, bias, 2351.5,
            self.candles(2351.0, 2352.0, 2351.5), 0.01,
        )
        self.assertIsNone(result)
        self.assertEqual(
            engine.diagnostics_snapshot()["decision_counts"]["absorption_delta_flip_missing"], 1
        )

    def test_delta_flip_must_finish_in_candidate_direction(self):
        sell = Signal(
            timestamp_ms=22, signal_type=SignalType.ABSORPTION,
            direction=Side.SELL, price_level=2352.5, strength=90,
        )
        candles = [
            Candle(timestamp_ms=1, open=2352.0, high=2352.2, low=2351.8,
                   close=2352.0, volume=100, buy_volume=70, sell_volume=30),
            Candle(timestamp_ms=2, open=2352.0, high=2352.2, low=2351.8,
                   close=2352.0, volume=100, buy_volume=25, sell_volume=75),
        ]
        self.assertTrue(SignalAggregator._has_same_direction_delta_flip(sell, candles))
        buy = Signal(
            timestamp_ms=23, signal_type=SignalType.ABSORPTION,
            direction=Side.BUY, price_level=2351.5, strength=90,
        )
        self.assertFalse(SignalAggregator._has_same_direction_delta_flip(buy, candles))

if __name__ == "__main__":
    unittest.main()
