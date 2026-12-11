from types import SimpleNamespace

from orderflow_system.main import _has_measured_profile


def measured_profile(**overrides):
    values = {
        "derived_candles": 0,
        "provenance_known": True,
        "total_volume": 125.0,
        "volume_at_price": {2350.0: 50.0, 2350.1: 75.0},
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def pipeline_with_profile(profile, diagnostics=None):
    return SimpleNamespace(
        profile_framing=SimpleNamespace(_profile_history=[profile] if profile is not None else []),
        stats={"profile_diagnostics": diagnostics or {
            "quality": "footprint_backed",
            "profile_levels_are_measured": True,
        }},
    )


def test_measured_footprint_profile_is_accepted():
    assert _has_measured_profile(pipeline_with_profile(measured_profile())) is True


def test_derived_or_mixed_profile_is_rejected():
    assert _has_measured_profile(
        pipeline_with_profile(measured_profile(derived_candles=1))
    ) is False


def test_missing_profile_is_rejected():
    assert _has_measured_profile(pipeline_with_profile(None)) is False


def test_empty_profile_is_rejected_even_if_diagnostics_claim_measured():
    profile = measured_profile(total_volume=0.0, volume_at_price={})
    assert _has_measured_profile(pipeline_with_profile(profile)) is False


def test_non_finite_profile_volume_is_rejected():
    profile = measured_profile(total_volume=float("nan"))
    assert _has_measured_profile(pipeline_with_profile(profile)) is False


def test_malformed_profile_diagnostics_fail_closed():
    pipeline = pipeline_with_profile(measured_profile())
    pipeline.stats = None
    assert _has_measured_profile(pipeline) is False


def test_legacy_profile_with_unknown_provenance_is_rejected():
    profile = measured_profile(provenance_known=False)
    assert _has_measured_profile(pipeline_with_profile(profile)) is False


def test_profile_diagnostics_must_agree_with_profile_data():
    profile = measured_profile()
    diagnostics = {"quality": "derived_or_mixed", "profile_levels_are_measured": False}
    assert _has_measured_profile(pipeline_with_profile(profile, diagnostics)) is False
