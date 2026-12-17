"""Core business logic for endpoint registration, idempotent publishing, delivery, and DLQ."""

import json
import random
import time
from datetime import datetime, timedelta

import httpx
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, joinedload

from app.config import Settings
from app.models import (
    Delivery,
    DeliveryAttempt,
    DeliveryStatus,
    Endpoint,
    Event,
    utc_now,
)
from app.queue import DeliveryQueue
from app.schemas import EndpointCreate, EventPublish
from app.security import generate_signing_secret, sign_payload

RETRYABLE_HTTP_STATUSES = {408, 429}
MAX_RESPONSE_BODY_CHARS = 1000


def create_endpoint(db: Session, data: EndpointCreate) -> Endpoint:
    """Register a new webhook destination and generate its signing secret."""
    endpoint = Endpoint(
        url=str(data.url),
        description=data.description,
        event_types=list(dict.fromkeys(data.event_types)),
        secret=generate_signing_secret(),
        is_active=True,
    )
    db.add(endpoint)
    db.commit()
    db.refresh(endpoint)
    return endpoint


def list_endpoints(db: Session) -> list[Endpoint]:
    """Return all registered endpoints ordered newest-first."""
    stmt = select(Endpoint).order_by(Endpoint.created_at.desc())
    return list(db.scalars(stmt).all())


def deactivate_endpoint(db: Session, endpoint_id: str) -> Endpoint | None:
    """Soft-disable an endpoint so future events are no longer dispatched to it."""
    endpoint = db.get(Endpoint, endpoint_id)
    if endpoint is None:
        return None
    endpoint.is_active = False
    db.commit()
    db.refresh(endpoint)
    return endpoint


def _endpoint_matches_event(endpoint: Endpoint, event_type: str) -> bool:
    """Return True if an endpoint subscribes to all events or specifically `event_type`."""
    return not endpoint.event_types or event_type in endpoint.event_types


def _load_event_with_deliveries(db: Session, event_id: str) -> Event:
    """Fetch an Event along with its Delivery rows."""
    stmt = select(Event).options(joinedload(Event.deliveries)).where(Event.id == event_id)
    return db.execute(stmt).unique().scalar_one()


def publish_event(
    db: Session,
    queue: DeliveryQueue,
    data: EventPublish,
    idempotency_key: str | None,
    max_attempts: int,
) -> tuple[Event, bool]:
    """Persist an event and enqueue one delivery per matching active endpoint.

    Returns `(event, idempotent_replay)`. If `idempotency_key` was already seen,
    returns the existing event without creating or enqueueing duplicate deliveries.
    """
    if idempotency_key:
        existing = db.scalar(
            select(Event).options(joinedload(Event.deliveries)).where(Event.idempotency_key == idempotency_key)
        )
        if existing is not None:
            return existing, True

    active_endpoints = list(db.scalars(select(Endpoint).where(Endpoint.is_active.is_(True))).all())
    matching_endpoints = [ep for ep in active_endpoints if _endpoint_matches_event(ep, data.event_type)]

    event = Event(
        event_type=data.event_type,
        payload=data.payload,
        idempotency_key=idempotency_key,
    )
    db.add(event)
    db.flush()

    deliveries = [
        Delivery(
            event_id=event.id,
            endpoint_id=ep.id,
            status=DeliveryStatus.PENDING,
            max_attempts=max_attempts,
        )
        for ep in matching_endpoints
    ]
    db.add_all(deliveries)

    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        if idempotency_key:
            existing = db.scalar(
                select(Event).options(joinedload(Event.deliveries)).where(Event.idempotency_key == idempotency_key)
            )
            if existing is not None:
                return existing, True
        raise

    for delivery in deliveries:
        queue.enqueue(delivery.id)

    return _load_event_with_deliveries(db, event.id), False


def compute_backoff_seconds(
    attempt_number: int,
    base_delay_seconds: int,
    max_delay_seconds: int,
    jitter: bool = True,
) -> float:
    """Compute exponential backoff delay (`base * 2^(attempt - 1)`) capped at `max_delay`."""
    exponential = min(base_delay_seconds * (2 ** max(attempt_number - 1, 0)), max_delay_seconds)
    if not jitter:
        return float(exponential)
    return float(exponential) + random.uniform(0.0, min(1.0, exponential * 0.25))


def is_retryable_status(status_code: int) -> bool:
    """Retry on server errors (5xx), 408 Request Timeout, and 429 Too Many Requests."""
    return status_code >= 500 or status_code in RETRYABLE_HTTP_STATUSES


def _mark_delivery_failed(
    delivery: Delivery,
    queue: DeliveryQueue,
    error_summary: str,
    retryable: bool,
    settings: Settings,
    now: datetime | None = None,
) -> None:
    """Transition a failed delivery to either `retrying` or `dlq`."""
    current_time = utc_now() if now is None else now
    delivery.last_error = error_summary

    if retryable and delivery.attempt_count < delivery.max_attempts:
        delay = compute_backoff_seconds(
            delivery.attempt_count,
            settings.base_retry_delay_seconds,
            settings.max_retry_delay_seconds,
        )
        next_retry = current_time + timedelta(seconds=delay)
        delivery.status = DeliveryStatus.RETRYING
        delivery.next_retry_at = next_retry
        queue.schedule_retry(delivery.id, next_retry.timestamp())
        return

    delivery.status = DeliveryStatus.DLQ
    delivery.next_retry_at = None
    delivery.dlq_at = current_time


def process_delivery(
    db: Session,
    queue: DeliveryQueue,
    http_client: httpx.Client,
    delivery_id: str,
    settings: Settings,
    now: datetime | None = None,
) -> Delivery | None:
    """Execute one HTTP delivery attempt and update status/retry/DLQ state."""
    stmt = (
        select(Delivery)
        .options(joinedload(Delivery.event), joinedload(Delivery.endpoint))
        .where(Delivery.id == delivery_id)
    )
    delivery = db.execute(stmt).scalar_one_or_none()
    if delivery is None:
        return None
    if delivery.status in (DeliveryStatus.DELIVERED, DeliveryStatus.DLQ):
        return delivery

    current_time = utc_now() if now is None else now
    if not delivery.endpoint.is_active:
        delivery.status = DeliveryStatus.DLQ
        delivery.dlq_at = current_time
        delivery.last_error = "Endpoint deactivated before delivery."
        db.commit()
        return delivery

    payload_bytes = json.dumps(delivery.event.payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    ts, signature = sign_payload(delivery.endpoint.secret, payload_bytes)
    headers = {
        "Content-Type": "application/json",
        "X-Webhook-Id": delivery.id,
        "X-Webhook-Event": delivery.event.event_type,
        "X-Webhook-Timestamp": str(ts),
        "X-Webhook-Signature": signature,
    }

    delivery.attempt_count += 1
    started = time.perf_counter()
    response_status: int | None = None
    response_body: str | None = None
    error_message: str | None = None
    succeeded = False
    retryable = True

    try:
        resp = http_client.post(
            delivery.endpoint.url,
            content=payload_bytes,
            headers=headers,
            timeout=settings.delivery_timeout_seconds,
        )
        response_status = resp.status_code
        response_body = resp.text[:MAX_RESPONSE_BODY_CHARS] if resp.text else ""
        if 200 <= resp.status_code < 300:
            succeeded = True
        else:
            error_message = f"HTTP {resp.status_code}"
            retryable = is_retryable_status(resp.status_code)
    except httpx.HTTPError as exc:
        error_message = f"{type(exc).__name__}: {exc}"
        retryable = True

    latency_ms = int((time.perf_counter() - started) * 1000)
    attempt = DeliveryAttempt(
        delivery_id=delivery.id,
        attempt_number=delivery.attempt_count,
        response_status=response_status,
        response_body=response_body,
        error_message=error_message,
        latency_ms=latency_ms,
    )
    db.add(attempt)

    if succeeded:
        delivery.status = DeliveryStatus.DELIVERED
        delivery.delivered_at = current_time
        delivery.next_retry_at = None
        delivery.last_error = None
    else:
        _mark_delivery_failed(
            delivery=delivery,
            queue=queue,
            error_summary=error_message or "Unknown delivery error",
            retryable=retryable,
            settings=settings,
            now=current_time,
        )

    db.commit()
    db.refresh(delivery)
    return delivery


def get_delivery(db: Session, delivery_id: str) -> Delivery | None:
    """Fetch a single delivery with all recorded attempt history."""
    stmt = select(Delivery).options(joinedload(Delivery.attempts)).where(Delivery.id == delivery_id)
    return db.execute(stmt).unique().scalar_one_or_none()


def list_dlq_deliveries(db: Session, limit: int = 100) -> list[Delivery]:
    """List deliveries currently parked in the Dead-Letter Queue."""
    stmt = (
        select(Delivery)
        .options(joinedload(Delivery.attempts))
        .where(Delivery.status == DeliveryStatus.DLQ)
        .order_by(Delivery.dlq_at.desc())
        .limit(limit)
    )
    return list(db.execute(stmt).unique().scalars().all())


def replay_dlq_delivery(db: Session, queue: DeliveryQueue, delivery_id: str) -> Delivery | None:
    """Reset a DLQ delivery back to pending and re-enqueue it for delivery."""
    delivery = db.get(Delivery, delivery_id)
    if delivery is None:
        return None
    if delivery.status != DeliveryStatus.DLQ:
        raise ValueError(f"Delivery {delivery_id} is '{delivery.status}', not 'dlq'.")

    delivery.status = DeliveryStatus.PENDING
    delivery.attempt_count = 0
    delivery.next_retry_at = None
    delivery.dlq_at = None
    delivery.last_error = None
    db.commit()

    queue.enqueue(delivery.id)
    return get_delivery(db, delivery.id)
