from orderflow_system.analytics.delta_confluences import DeltaConfluence
from orderflow_system.analytics.delta_study import BaselineTrade, compare_delta_overlays


SOURCE = "binance:spot:aggTrades"
INSTRUMENT = "PAXGUSDT"


def _event(name, direction, timestamp):
    return DeltaConfluence(
        name=name, direction=direction, timestamp_ms=timestamp, delta=1.0,
        delta_pct=0.2, total_volume=10.0, evidence={},
        source_id=SOURCE, venue="binance", market="spot", instrument=INSTRUMENT)


def test_overlay_study_is_paired_no_lookahead_and_direction_matched():
    trades = [
        BaselineTrade("t1", 1_000, "BUY", 2.0),
        BaselineTrade("t2", 2_000, "SELL", -1.0),
        BaselineTrade("t3", 3_000, "BUY", -1.0),
    ]
    events = [
        _event("delta_flip", "BUY", 900),
        _event("delta_flip", "SELL", 1_500),
        _event("delta_flip", "BUY", 1_100),  # future relative to t1: cannot confirm it
        _event("delta_flip", "BUY", 2_900),
        _event("delta_surge", "BUY", 900),
        _event("delta_surge", "BUY", 1_900),  # wrong direction for t2
        _event("delta_surge", "BUY", 2_900),
    ]
    result = compare_delta_overlays(
        trades, events, expected_source_id=SOURCE, expected_instrument=INSTRUMENT,
        max_age_ms=1_000, oos_start_ms=2_500, bootstrap_samples=200, seed=7)
    assert result["baseline"]["trades"] == 3
    assert result["overlays"]["delta_flip"]["full"]["trades"] == 3
    assert result["overlays"]["delta_surge"]["full"]["trades"] == 2
    assert result["overlays"]["delta_surge"]["out_of_sample"]["trades"] == 1
    assert result["baseline_out_of_sample"]["trades"] == 1
    assert result["overlays"]["delta_surge"]["out_of_sample_vs_baseline"]["trade_retention_pct"] == 100.0
    assert result["overlays"]["delta_flip"]["full_vs_baseline"]["paired_delta_expectancy_ci95_low"] == 0.0
    assert result["overlays"]["delta_flip"]["full_vs_baseline"]["paired_delta_expectancy_ci95_high"] == 0.0
    assert result["method"].startswith("paired baseline-trade filter")


def test_overlay_study_reports_zero_trade_variants_when_no_events_fire():
    trades = [BaselineTrade("t1", 1_000, "BUY", 1.0)]
    result = compare_delta_overlays(
        trades, [], expected_source_id=SOURCE, expected_instrument=INSTRUMENT,
        overlay_names=("delta_flip", "delta_surge"), bootstrap_samples=100)
    assert result["overlays"]["delta_flip"]["full"]["trades"] == 0
    assert result["overlays"]["delta_surge"]["full"]["trades"] == 0


def test_overlay_study_rejects_wrong_source_or_instrument():
    trades = [BaselineTrade("t1", 1_000, "BUY", 1.0)]
    wrong = DeltaConfluence(
        name="delta_flip", direction="BUY", timestamp_ms=900, delta=1.0,
        delta_pct=0.2, total_volume=10.0, evidence={},
        source_id="hyperliquid:xyz:GOLD", venue="hyperliquid", market="hip3",
        instrument="XAUUSDT")
    try:
        compare_delta_overlays(
            trades, [wrong], expected_source_id=SOURCE, expected_instrument=INSTRUMENT)
    except ValueError as exc:
        assert "source/instrument" in str(exc)
    else:
        raise AssertionError("cross-source confluences must be rejected")


def test_overlay_study_rejects_future_only_or_stale_events():
    trades = [BaselineTrade("t1", 10_000, "BUY", 1.0)]
    events = [
        _event("delta_flip", "BUY", 10_001),
        _event("delta_surge", "BUY", 1_000),
    ]
    result = compare_delta_overlays(
        trades, events, expected_source_id=SOURCE, expected_instrument=INSTRUMENT,
        max_age_ms=500, bootstrap_samples=100)
    assert result["overlays"]["delta_flip"]["full"]["trades"] == 0
    assert result["overlays"]["delta_surge"]["full"]["trades"] == 0


def test_overlay_study_reports_trade_level_metrics():
    trades = [
        BaselineTrade("t1", 1_000, "BUY", 2.0),
        BaselineTrade("t2", 2_000, "SELL", -1.0),
        BaselineTrade("t3", 3_000, "BUY", 2.0),
    ]
    events = [_event("delta_flip", "BUY", 900), _event("delta_flip", "SELL", 1_900),
              _event("delta_flip", "BUY", 2_900)]
    result = compare_delta_overlays(
        trades, events, expected_source_id=SOURCE, expected_instrument=INSTRUMENT,
        max_age_ms=500, bootstrap_samples=100)
    metrics = result["overlays"]["delta_flip"]["full"]
    assert metrics["trades"] == 3
    assert metrics["wins"] == 2 and metrics["losses"] == 1
    assert metrics["net_r"] == 3.0
    assert metrics["expectancy_r"] == 1.0
    assert metrics["profit_factor"] == 4.0
    assert metrics["expectancy_ci95_low"] is not None
