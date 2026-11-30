"""Tests for the hosted Freyr/ModFlow service boundary."""
import hashlib
import hmac
import time
from enum import Enum

from orderflow_system.freyr_service import _json_value, _verify_request


def test_modflow_request_signature_accepts_valid_request(monkeypatch):
    secret = "test-shared-secret-that-is-at-least-32-bytes"
    monkeypatch.setenv("FREYR_MODFLOW_SHARED_SECRET", secret)
    timestamp = str(int(time.time()))
    canonical = f"{timestamp}\nGET\n/v1/signals\n".encode()
    signature = hmac.new(secret.encode(), canonical, hashlib.sha256).hexdigest()

    assert _verify_request("GET", "/v1/signals", timestamp, signature)


def test_modflow_request_signature_rejects_expired_request(monkeypatch):
    monkeypatch.setenv("FREYR_MODFLOW_SHARED_SECRET", "test-shared-secret-that-is-at-least-32-bytes")
    timestamp = str(int(time.time()) - 120)
    assert not _verify_request("GET", "/v1/signals", timestamp, "0" * 64)


def test_modflow_request_signature_rejects_wrong_signature(monkeypatch):
    monkeypatch.setenv("FREYR_MODFLOW_SHARED_SECRET", "test-shared-secret-that-is-at-least-32-bytes")
    timestamp = str(int(time.time()))
    assert not _verify_request("GET", "/v1/signals", timestamp, "0" * 64)


def test_json_value_converts_enums():
    class Direction(Enum):
        BUY = "buy"

    assert _json_value({"direction": Direction.BUY}) == {"direction": "buy"}
