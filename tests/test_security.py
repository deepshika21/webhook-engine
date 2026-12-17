"""Tests for HMAC-SHA256 webhook signing and verification."""

from app.security import generate_signing_secret, sign_payload, verify_signature


def test_sign_and_verify_valid_payload():
    secret = generate_signing_secret()
    payload = b'{"order_id":"ord_1"}'
    ts, header = sign_payload(secret, payload, timestamp=1_700_000_000)

    assert ts == 1_700_000_000
    assert verify_signature(secret, payload, header, tolerance_seconds=300, now=1_700_000_060)


def test_verify_rejects_tampered_payload_or_wrong_secret():
    secret = generate_signing_secret()
    _, header = sign_payload(secret, b'{"amount":100}', timestamp=1_700_000_000)

    assert not verify_signature(secret, b'{"amount":999}', header, now=1_700_000_010)
    assert not verify_signature("whsec_wrong", b'{"amount":100}', header, now=1_700_000_010)


def test_verify_rejects_expired_or_malformed_header():
    secret = generate_signing_secret()
    payload = b'{"ok":true}'
    _, header = sign_payload(secret, payload, timestamp=1_700_000_000)

    assert not verify_signature(secret, payload, header, tolerance_seconds=60, now=1_700_000_120)
    assert not verify_signature(secret, payload, "invalid-header", now=1_700_000_000)
