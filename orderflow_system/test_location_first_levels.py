import unittest

from orderflow_system.analytics.volume_profile import VolumeProfileEngine
from orderflow_system.config.settings import get_gold_config
from orderflow_system.data.models import VolumeProfileResult
from orderflow_system.data.models import Side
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


if __name__ == "__main__":
    unittest.main()
