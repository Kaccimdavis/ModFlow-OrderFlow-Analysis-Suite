from datetime import datetime, timezone

import pytest

from orderflow_system.analytics.broker_time import (
    broker_server_to_utc,
    server_offset_hours,
)


def test_justmarkets_server_offset_matches_observed_eu_dst_switches():
    assert server_offset_hours(datetime(2023, 3, 24, 23, 58)) == 2
    assert server_offset_hours(datetime(2023, 3, 31, 23, 58)) == 3
    assert server_offset_hours(datetime(2023, 10, 23, 23, 57)) == 3
    assert server_offset_hours(datetime(2023, 10, 30, 22, 57)) == 2


def test_broker_server_timestamp_converts_to_utc():
    assert broker_server_to_utc(datetime(2023, 3, 24, 23, 58)) == datetime(
        2023, 3, 24, 21, 58, tzinfo=timezone.utc)
    assert broker_server_to_utc(datetime(2023, 3, 31, 23, 58)) == datetime(
        2023, 3, 31, 20, 58, tzinfo=timezone.utc)


def test_broker_server_converter_rejects_dst_transition_hour():
    with pytest.raises(ValueError, match="nonexistent"):
        broker_server_to_utc(datetime(2023, 3, 26, 3, 30))
    with pytest.raises(ValueError, match="ambiguous"):
        broker_server_to_utc(datetime(2023, 10, 29, 3, 30))
    with pytest.raises(ValueError, match="naive"):
        broker_server_to_utc(datetime(2023, 4, 1, 12, tzinfo=timezone.utc))
