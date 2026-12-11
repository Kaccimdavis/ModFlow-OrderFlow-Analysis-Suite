import unittest
from datetime import datetime, timezone

from orderflow_system.analytics.volume_profile import VolumeProfileEngine
from orderflow_system.config.settings import get_gold_config
from orderflow_system.data.models import Candle, FootprintLevel, Side, VolumeProfileResult
from orderflow_system.main import InstrumentPipeline
from orderflow_system.signals.profile_framing import LevelType, ProfileFramingEngine


class LocationFirstLevelTests(unittest.TestCase):
    @staticmethod
    def profile(date, poc, prices, *, derived=0, provenance=True):
        return VolumeProfileResult(
            session_date=date,
            poc=poc,
            vah=max(prices),
            val=min(prices),
            volume_at_price={price: 10.0 for price in prices},
            total_volume=10.0 * len(prices),
            shape="d_shape",
            derived_candles=derived,
            provenance_known=provenance,
        )

    def test_untraded_prior_poc_is_added_as_directional_magnet(self):
        engine = ProfileFramingEngine()
        engine.add_profile(self.profile("2026-12-09", 100.0, [99.0, 100.0, 101.0]))
        engine.add_profile(self.profile("2026-12-10", 105.0, [104.0, 105.0, 106.0]))

        bias = engine.analyze(current_price=95.0)
        virgin = [level for level in bias.qualified_levels if level.level_type == LevelType.VIRGIN_POC]

        self.assertEqual(len(virgin), 1)
        self.assertEqual(virgin[0].price, 100.0)
        self.assertEqual(virgin[0].direction, Side.BUY)
        self.assertIn("directional magnet", virgin[0].notes)

    def test_prior_poc_is_not_virgin_after_later_profile_trades_through_it(self):
        engine = ProfileFramingEngine()
        engine.add_profile(self.profile("2026-12-09", 100.0, [99.0, 100.0, 101.0]))
        engine.add_profile(self.profile("2026-12-10", 100.0, [99.0, 100.0, 101.0]))

        bias = engine.analyze(current_price=95.0)
        virgin = [level for level in bias.qualified_levels if level.level_type == LevelType.VIRGIN_POC]

        self.assertEqual(virgin, [])

    def test_unknown_or_derived_profile_cannot_create_virgin_poc(self):
        engine = ProfileFramingEngine()
        engine.add_profile(self.profile("2026-12-09", 100.0, [99.0, 100.0, 101.0], derived=2))
        engine.add_profile(self.profile("2026-12-10", 105.0, [104.0, 105.0, 106.0]))

        bias = engine.analyze(current_price=95.0)
        virgin = [level for level in bias.qualified_levels if level.level_type == LevelType.VIRGIN_POC]

        self.assertEqual(virgin, [])



    def test_intraday_profile_refresh_replaces_same_session_instead_of_adding_day(self):
        engine = ProfileFramingEngine()
        first = self.profile("2026-12-10", 100.0, [99.0, 100.0, 101.0])
        refreshed = self.profile("2026-12-10", 105.0, [104.0, 105.0, 106.0])
        engine.add_profile(first)
        engine.add_profile(refreshed)

        self.assertEqual(len(engine.profile_history), 1)
        self.assertEqual(engine.profile_history[0].poc, 105.0)

    def test_repeated_same_session_refresh_cannot_mark_old_intraday_poc_virgin(self):
        engine = ProfileFramingEngine()
        engine.add_profile(self.profile("2026-12-10", 100.0, [99.0, 100.0, 101.0]))
        engine.add_profile(self.profile("2026-12-10", 105.0, [104.0, 105.0, 106.0]))

        bias = engine.analyze(current_price=95.0)
        virgin = [level for level in bias.qualified_levels if level.level_type == LevelType.VIRGIN_POC]

        self.assertEqual(virgin, [])



    def test_incremental_volume_map_preserves_measured_provenance(self):
        engine = VolumeProfileEngine(get_gold_config().volume_profile)
        profile = engine.compute_from_volume_at_price(
            {100.0: 12.0, 100.1: 30.0, 100.2: 18.0},
            session_date="2026-12-11",
            derived_candles=0,
            provenance_known=True,
        )

        self.assertGreater(profile.total_volume, 0)
        self.assertTrue(profile.provenance_known)
        self.assertEqual(profile.derived_candles, 0)

    def test_incremental_volume_map_retains_derived_candle_warning(self):
        engine = VolumeProfileEngine(get_gold_config().volume_profile)
        profile = engine.compute_from_volume_at_price(
            {100.0: 12.0, 100.1: 30.0, 100.2: 18.0},
            session_date="2026-12-11",
            derived_candles=1,
            provenance_known=True,
        )

        self.assertTrue(profile.provenance_known)
        self.assertEqual(profile.derived_candles, 1)



    def test_pipeline_accumulates_actual_footprint_beyond_candle_retention_window(self):
        pipeline = InstrumentPipeline(get_gold_config())
        start = int(datetime(2026, 12, 11, 0, 1, tzinfo=timezone.utc).timestamp() * 1000)
        step = pipeline.config.tick_size
        for index in range(250):
            price = 2300.0 + index * step
            candle = Candle(
                timestamp_ms=start + index * 60_000,
                open=price, high=price + 0.01, low=price - 0.01, close=price,
                volume=7.0,
                footprint={price: FootprintLevel(price=price, bid_volume=3.0, ask_volume=4.0)},
            )
            pipeline._accumulate_session_profile(candle)

        profile = pipeline.build_session_profile("2026-12-11")
        self.assertIsNotNone(profile)
        self.assertEqual(profile.derived_candles, 0)
        self.assertTrue(profile.provenance_known)
        self.assertEqual(len(profile.volume_at_price), 250)
        self.assertAlmostEqual(profile.total_volume, 1750.0)

    def test_pipeline_marks_missing_footprint_candles_as_derived(self):
        pipeline = InstrumentPipeline(get_gold_config())
        timestamp = int(datetime(2026, 12, 11, 0, 1, tzinfo=timezone.utc).timestamp() * 1000)
        candle = Candle(
            timestamp_ms=timestamp, open=2300.0, high=2301.0,
            low=2299.0, close=2300.5, volume=10.0,
        )
        pipeline._accumulate_session_profile(candle)
        profile = pipeline.build_session_profile("2026-12-11")

        self.assertIsNotNone(profile)
        self.assertEqual(profile.derived_candles, 1)


if __name__ == "__main__":
    unittest.main()
