"""HMAC-SHA256 webhook signing and signature verification helpers."""

import hashlib
import hmac
import secrets
import time


def generate_signing_secret() -> str:
    """Generate a high-entropy webhook signing secret."""
    return f"whsec_{secrets.token_hex(24)}"


def sign_payload(secret: str, payload_bytes: bytes, timestamp: int | None = None) -> tuple[int, str]:
    """Compute a Stripe-style `t=<ts>,v1=<hmac>` signature header.

    Signing `timestamp + '.' + payload` prevents replay attacks when receivers
    check that the timestamp is recent.
    """
    ts = int(time.time()) if timestamp is None else timestamp
    signed_content = f"{ts}.".encode() + payload_bytes
    digest = hmac.new(secret.encode("utf-8"), signed_content, hashlib.sha256).hexdigest()
    return ts, f"t={ts},v1={digest}"


def verify_signature(
    secret: str,
    payload_bytes: bytes,
    signature_header: str,
    tolerance_seconds: int = 300,
    now: int | None = None,
) -> bool:
    """Verify an incoming `X-Webhook-Signature` header in constant time."""
    parts = dict(item.split("=", 1) for item in signature_header.split(",") if "=" in item)
    if "t" not in parts or "v1" not in parts:
        return False
    try:
        ts = int(parts["t"])
    except ValueError:
        return False

    current_ts = int(time.time()) if now is None else now
    if abs(current_ts - ts) > tolerance_seconds:
        return False

    _, expected = sign_payload(secret, payload_bytes, timestamp=ts)
    expected_v1 = expected.split("v1=", 1)[1]
    return hmac.compare_digest(parts["v1"], expected_v1)
