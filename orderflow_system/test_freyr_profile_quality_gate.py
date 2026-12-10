from types import SimpleNamespace

from orderflow_system.main import _has_measured_profile


def test_measured_footprint_profile_is_accepted():
    pipeline = SimpleNamespace(stats={
        "profile_diagnostics": {
            "quality": "footprint_backed",
            "profile_levels_are_measured": True,
        }
    })
    assert _has_measured_profile(pipeline) is True


def test_derived_or_mixed_profile_is_rejected():
    pipeline = SimpleNamespace(stats={
        "profile_diagnostics": {
            "quality": "derived_or_mixed",
            "profile_levels_are_measured": False,
        }
    })
    assert _has_measured_profile(pipeline) is False


def test_missing_profile_is_rejected():
    pipeline = SimpleNamespace(stats={"profile_diagnostics": {"quality": "unavailable"}})
    assert _has_measured_profile(pipeline) is False


def test_malformed_profile_diagnostics_fail_closed():
    pipeline = SimpleNamespace(stats=None)
    assert _has_measured_profile(pipeline) is False
