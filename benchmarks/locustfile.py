"""Locust load test for measuring event ingestion throughput and latency.

Run locally against the API:
    locust -f benchmarks/locustfile.py --host http://localhost:8000
"""

import uuid

from locust import HttpUser, between, task


class WebhookPublisherUser(HttpUser):
    """Simulates producers publishing events with unique idempotency keys."""

    wait_time = between(0.05, 0.2)

    @task
    def publish_order_paid(self) -> None:
        key = str(uuid.uuid4())
        self.client.post(
            "/events",
            json={
                "event_type": "order.paid",
                "payload": {"order_id": f"ord_{key[:8]}", "amount_cents": 4900},
            },
            headers={"Idempotency-Key": key},
            name="/events",
        )
