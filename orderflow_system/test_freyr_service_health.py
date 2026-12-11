from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace

from orderflow_system.config.settings import DataSource
from orderflow_system.freyr_service import health, readiness


def _request(*, age_ms: int, running: bool = True, store_healthy: bool = True):
    now_ms = int(time.time() * 1000)
    pipeline = SimpleNamespace(
        _tick_count=25,
        _last_tick_timestamp_ms=now_ms - age_ms,
        orderbook_tracker=SimpleNamespace(latest_snapshot=None),
    )
    engine = SimpleNamespace(
        _running=running,
        pipelines={"XAUUSDT": pipeline},
        _last_candles={"XAUUSDT": SimpleNamespace(timestamp_ms=now_ms - age_ms)},
    )
    app = SimpleNamespace(state=SimpleNamespace(
        engine=engine,
        data_source=DataSource.BINANCE,
        event_store=SimpleNamespace(healthy=store_healthy),
        market_source="test-source",
    ))
    return SimpleNamespace(app=app)


def _payload(response):
    return json.loads(response.body.decode("utf-8"))


def test_render_liveness_stays_healthy_during_market_data_gap():
    response = asyncio.run(health(_request(age_ms=240_000)))
    payload = _payload(response)

    assert response.status_code == 200
    assert payload["live"] is True
    assert payload["ready"] is False
    assert payload["market_data_fresh"] is False


def test_readiness_fails_closed_when_market_data_is_stale():
    response = asyncio.run(readiness(_request(age_ms=240_000)))

    assert response.status_code == 503
    assert _payload(response)["ready"] is False


def test_readiness_passes_when_market_data_and_store_are_healthy():
    response = asyncio.run(readiness(_request(age_ms=30_000)))

    assert response.status_code == 200
    assert _payload(response)["ready"] is True


def test_liveness_fails_when_engine_is_stopped():
    response = asyncio.run(health(_request(age_ms=30_000, running=False)))

    assert response.status_code == 503
    assert _payload(response)["live"] is False


def _contains_sensitive_key(value, sensitive_keys):
    if isinstance(value, dict):
        return any(key in sensitive_keys or _contains_sensitive_key(child, sensitive_keys)
                   for key, child in value.items())
    if isinstance(value, list):
        return any(_contains_sensitive_key(child, sensitive_keys) for child in value)
    return False


def test_public_health_and_readiness_do_not_expose_signal_diagnostics():
    health_response = asyncio.run(health(_request(age_ms=30_000)))
    ready_response = asyncio.run(readiness(_request(age_ms=30_000)))

    sensitive_keys = {
        "signal_diagnostics", "pattern_diagnostics", "profile_diagnostics",
        "market_data_classification",
    }
    assert not _contains_sensitive_key(_payload(health_response), sensitive_keys)
    assert not _contains_sensitive_key(_payload(ready_response), sensitive_keys)


def test_readiness_fails_when_event_store_is_unhealthy():
    response = asyncio.run(readiness(_request(age_ms=30_000, store_healthy=False)))

    assert response.status_code == 503
    assert _payload(response)["ready"] is False
