"""Unit tests for webhook delivery execution, exponential backoff retries, and DLQ."""

from datetime import UTC, datetime, timedelta

import httpx
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.config import Settings
from app.models import DeliveryStatus, Endpoint
from app.queue import InMemoryDeliveryQueue
from app.security import verify_signature
from app.services import process_delivery


def _mock_client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


def test_worker_delivers_signed_webhook_on_200(
    client: TestClient,
    db_session: Session,
    queue: InMemoryDeliveryQueue,
    test_settings: Settings,
):
    ep = client.post("/endpoints", json={"url": "https://receiver.test/webhook", "event_types": ["order.paid"]}).json()
    pub = client.post("/events", json={"event_type": "order.paid", "payload": {"amount": 500}}).json()
    delivery_id = queue.pop()
    assert delivery_id == pub["deliveries"][0]["id"]

    captured: dict = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["headers"] = dict(request.headers)
        captured["body"] = request.content
        return httpx.Response(200, text="accepted")

    with _mock_client(handler) as http_client:
        result = process_delivery(db_session, queue, http_client, delivery_id, test_settings)

    assert result is not None
    assert result.status == DeliveryStatus.DELIVERED
    assert result.attempt_count == 1
    assert verify_signature(ep["secret"], captured["body"], captured["headers"]["x-webhook-signature"])


def test_worker_retries_503_then_moves_to_dlq(
    client: TestClient,
    db_session: Session,
    queue: InMemoryDeliveryQueue,
    test_settings: Settings,
):
    client.post("/endpoints", json={"url": "https://flaky.test/webhook", "event_types": []})
    client.post("/events", json={"event_type": "order.paid", "payload": {"id": 1}})
    delivery_id = queue.pop()
    assert delivery_id is not None

    def fail_503(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="unavailable")

    base_now = datetime(2026, 1, 1, tzinfo=UTC)
    with _mock_client(fail_503) as http_client:
        # Attempt 1 -> retrying
        d1 = process_delivery(db_session, queue, http_client, delivery_id, test_settings, now=base_now)
        assert d1 is not None and d1.status == DeliveryStatus.RETRYING
        assert len(queue.delayed) == 1

        # Promote due retry after enough time passes -> Attempt 2 -> retrying
        queue.promote_due_retries(now_epoch=(base_now + timedelta(seconds=60)).timestamp())
        d2 = process_delivery(
            db_session, queue, http_client, queue.pop(), test_settings, now=base_now + timedelta(seconds=60)
        )
        assert d2 is not None and d2.status == DeliveryStatus.RETRYING

        # Attempt 3 (max_attempts=3) -> DLQ
        queue.promote_due_retries(now_epoch=(base_now + timedelta(seconds=180)).timestamp())
        d3 = process_delivery(
            db_session, queue, http_client, queue.pop(), test_settings, now=base_now + timedelta(seconds=180)
        )
        assert d3 is not None
        assert d3.status == DeliveryStatus.DLQ
        assert d3.attempt_count == 3
        assert d3.dlq_at is not None


def test_worker_moves_400_straight_to_dlq_without_retry(
    client: TestClient,
    db_session: Session,
    queue: InMemoryDeliveryQueue,
    test_settings: Settings,
):
    client.post("/endpoints", json={"url": "https://bad.test/webhook", "event_types": []})
    client.post("/events", json={"event_type": "order.paid", "payload": {"id": 2}})
    delivery_id = queue.pop()
    assert delivery_id is not None

    def fail_400(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(400, text="bad payload")

    with _mock_client(fail_400) as http_client:
        result = process_delivery(db_session, queue, http_client, delivery_id, test_settings)

    assert result is not None
    assert result.status == DeliveryStatus.DLQ
    assert result.attempt_count == 1
    assert len(queue.delayed) == 0


def test_worker_retries_network_timeout(
    client: TestClient,
    db_session: Session,
    queue: InMemoryDeliveryQueue,
    test_settings: Settings,
):
    ep = client.post("/endpoints", json={"url": "https://timeout.test/webhook", "event_types": []}).json()
    assert db_session.get(Endpoint, ep["id"]) is not None
    client.post("/events", json={"event_type": "order.paid", "payload": {"id": 3}})
    delivery_id = queue.pop()
    assert delivery_id is not None

    def raise_connect(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectTimeout("timed out", request=request)

    with _mock_client(raise_connect) as http_client:
        result = process_delivery(db_session, queue, http_client, delivery_id, test_settings)

    assert result is not None
    assert result.status == DeliveryStatus.RETRYING
    assert "ConnectTimeout" in (result.last_error or "")
    assert len(queue.delayed) == 1
