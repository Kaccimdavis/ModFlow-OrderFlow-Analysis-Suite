from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from orderflow_system.desktop.freyr_bridge import (
    _event_payload,
    _verify_request,
)
import hashlib
import hmac
import time


def _aggregate():
    evidence = SimpleNamespace(
        timestamp_ms=1_800_000_000_000,
        signal_type=SimpleNamespace(value="absorption"),
        direction=SimpleNamespace(value="buy"),
        price_level=2650.5,
        strength=82.0,
        details={"delta": 120.0},
    )
    return SimpleNamespace(
        timestamp_ms=1_800_000_000_000,
        symbol="XAUUSDT",
        direction=SimpleNamespace(value="buy"),
        composite_score=78.0,
        action="enter",
        entry_price=2650.5,
        suggested_sl=2645.5,
        suggested_tp=2660.5,
        risk_reward=2.0,
        observed_price=2650.5,
        notes="Absorption at qualified level",
        signals=[evidence],
    )


def test_event_payload_matches_freyr_wire_contract():
    payload = _event_payload(_aggregate())
    assert payload["symbol"] == "XAUUSDT"
    assert payload["direction"] == "buy"
    assert payload["action"] == "enter"
    assert payload["risk_reward"] == 2.0
    assert len(payload["event_id"]) == 64
    assert payload["signals"][0]["signal_type"] == "absorption"


def test_request_hmac_and_nonce_replay_protection():
    secret = b"x" * 40
    timestamp = str(int(time.time()))
    nonce = "test-unique-nonce"
    canonical = f"{timestamp}\n{nonce}\nGET\n/v1/signals\n".encode()
    signature = hmac.new(secret, canonical, hashlib.sha256).hexdigest()

    _verify_request(timestamp, nonce, signature, secret)
    with pytest.raises(HTTPException) as exc:
        _verify_request(timestamp, nonce, signature, secret)
    assert exc.value.status_code == 401


def test_request_rejects_invalid_signature():
    secret = b"x" * 40
    with pytest.raises(HTTPException) as exc:
        _verify_request(str(int(time.time())), "bad-signature-nonce", "0" * 64, secret)
    assert exc.value.status_code == 401
