"""API integration tests for endpoints, idempotency, and DLQ replay."""

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import Delivery, DeliveryStatus
from app.queue import InMemoryDeliveryQueue


def test_health_check(client: TestClient):
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_endpoint_lifecycle_hides_secret_on_list(client: TestClient):
    create_resp = client.post(
        "/endpoints",
        json={"url": "https://example.com/hook", "description": "Orders", "event_types": ["order.paid"]},
    )
    assert create_resp.status_code == 201
    created = create_resp.json()
    assert created["secret"].startswith("whsec_")

    list_resp = client.get("/endpoints")
    assert list_resp.status_code == 200
    items = list_resp.json()
    assert len(items) == 1
    assert "secret" not in items[0]

    del_resp = client.delete(f"/endpoints/{created['id']}")
    assert del_resp.status_code == 200
    assert del_resp.json()["is_active"] is False


def test_publish_event_routing_and_idempotency(client: TestClient, queue: InMemoryDeliveryQueue):
    ep_orders = client.post(
        "/endpoints",
        json={"url": "https://example.com/orders", "event_types": ["order.paid"]},
    ).json()
    client.post(
        "/endpoints",
        json={"url": "https://example.com/users", "event_types": ["user.created"]},
    )

    first = client.post(
        "/events",
        headers={"Idempotency-Key": "idem-123"},
        json={"event_type": "order.paid", "payload": {"order_id": "o_1"}},
    )
    assert first.status_code == 202
    first_data = first.json()
    assert first_data["idempotent_replay"] is False
    assert first_data["enqueued_deliveries"] == 1
    assert first_data["deliveries"][0]["endpoint_id"] == ep_orders["id"]
    assert len(queue.ready) == 1

    second = client.post(
        "/events",
        headers={"Idempotency-Key": "idem-123"},
        json={"event_type": "order.paid", "payload": {"order_id": "o_1"}},
    )
    assert second.status_code == 202
    second_data = second.json()
    assert second_data["idempotent_replay"] is True
    assert second_data["enqueued_deliveries"] == 0
    assert second_data["event_id"] == first_data["event_id"]
    assert len(queue.ready) == 1


def test_dlq_listing_and_replay(client: TestClient, db_session: Session, queue: InMemoryDeliveryQueue):
    client.post("/endpoints", json={"url": "https://example.com/hook", "event_types": []})
    pub = client.post("/events", json={"event_type": "invoice.sent", "payload": {"id": 42}}).json()
    delivery_id = pub["deliveries"][0]["id"]
    queue.pop()

    # Replay before DLQ returns 409 Conflict
    conflict = client.post(f"/dlq/{delivery_id}/replay")
    assert conflict.status_code == 409

    # Move delivery to DLQ as the worker would after max retries
    delivery = db_session.get(Delivery, delivery_id)
    assert delivery is not None
    delivery.status = DeliveryStatus.DLQ
    delivery.attempt_count = 3
    delivery.last_error = "HTTP 503"
    db_session.commit()

    dlq_items = client.get("/dlq").json()
    assert len(dlq_items) == 1
    assert dlq_items[0]["id"] == delivery_id

    replay = client.post(f"/dlq/{delivery_id}/replay")
    assert replay.status_code == 200
    replayed = replay.json()
    assert replayed["status"] == DeliveryStatus.PENDING
    assert replayed["attempt_count"] == 0
    assert queue.pop() == delivery_id


def test_publish_event_fans_out_to_multiple_matching_endpoints(
    client: TestClient,
    queue: InMemoryDeliveryQueue,
):
    client.post("/endpoints", json={"url": "https://example.com/a", "event_types": ["order.paid"]})
    client.post("/endpoints", json={"url": "https://example.com/b", "event_types": []})

    resp = client.post("/events", json={"event_type": "order.paid", "payload": {"id": 99}})
    assert resp.status_code == 202
    data = resp.json()
    assert data["enqueued_deliveries"] == 2
    assert len(data["deliveries"]) == 2
    assert len(queue.ready) == 2

