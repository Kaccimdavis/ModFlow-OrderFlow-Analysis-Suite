import unittest

from orderflow_system.config.settings import BiasDirection
from orderflow_system.data.models import Candle, Side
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

    def test_signal_diagnostics_count_rejections(self):
        engine = SignalAggregator(min_rr_ratio=1.8)
        engine.record_decision("score_below_threshold", "XAUUSDT", score=52.0, required=55.0)
        snapshot = engine.diagnostics_snapshot()
        self.assertEqual(snapshot["decision_counts"]["score_below_threshold"], 1)
        self.assertEqual(snapshot["last_decision"]["reason"], "score_below_threshold")
        self.assertEqual(snapshot["thresholds"]["min_rr_ratio"], 1.8)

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


if __name__ == "__main__":
    unittest.main()
