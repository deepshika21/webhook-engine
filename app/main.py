"""FastAPI application and HTTP routes for the Webhook Delivery & Retry Engine."""

from functools import lru_cache
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Query, status
from sqlalchemy import text
from sqlalchemy.orm import Session

from app import services
from app.config import Settings, get_settings
from app.database import get_db
from app.queue import DeliveryQueue, RedisDeliveryQueue
from app.schemas import (
    DeliveryResponse,
    EndpointCreate,
    EndpointCreatedResponse,
    EndpointResponse,
    EventPublish,
    EventPublishResponse,
)

app = FastAPI(
    title="Webhook Delivery & Retry Engine",
    description=(
        "Reliable webhook dispatch with HMAC-SHA256 signing, idempotency, "
        "exponential backoff, and DLQ replay."
    ),
    version="0.1.0",
)


@lru_cache
def _default_redis_queue() -> RedisDeliveryQueue:
    settings = get_settings()
    return RedisDeliveryQueue(
        redis_url=settings.redis_url,
        queue_key=settings.redis_queue_key,
        retry_zset_key=settings.redis_retry_zset_key,
    )


def get_queue() -> DeliveryQueue:
    """Dependency returning the active delivery queue (overridden in tests)."""
    return _default_redis_queue()


DbDep = Annotated[Session, Depends(get_db)]
QueueDep = Annotated[DeliveryQueue, Depends(get_queue)]
SettingsDep = Annotated[Settings, Depends(get_settings)]


@app.get("/health", tags=["system"])
def health_check(db: DbDep) -> dict[str, str]:
    """Verify database connectivity."""
    db.execute(text("SELECT 1"))
    return {"status": "ok"}


@app.post(
    "/endpoints",
    response_model=EndpointCreatedResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["endpoints"],
)
def register_endpoint(body: EndpointCreate, db: DbDep):
    """Register a webhook receiver URL and return its one-time HMAC signing secret."""
    return services.create_endpoint(db, body)


@app.get("/endpoints", response_model=list[EndpointResponse], tags=["endpoints"])
def get_endpoints(db: DbDep):
    """List all registered webhook endpoints."""
    return services.list_endpoints(db)


@app.delete("/endpoints/{endpoint_id}", response_model=EndpointResponse, tags=["endpoints"])
def delete_endpoint(endpoint_id: str, db: DbDep):
    """Deactivate a webhook endpoint so it stops receiving new events."""
    endpoint = services.deactivate_endpoint(db, endpoint_id)
    if endpoint is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Endpoint not found")
    return endpoint


@app.post("/events", response_model=EventPublishResponse, status_code=status.HTTP_202_ACCEPTED, tags=["events"])
def publish_event(
    body: EventPublish,
    db: DbDep,
    queue: QueueDep,
    settings: SettingsDep,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
):
    """Publish an event to all matching active endpoints with optional idempotency deduplication."""
    event, replayed = services.publish_event(
        db=db,
        queue=queue,
        data=body,
        idempotency_key=idempotency_key,
        max_attempts=settings.max_delivery_attempts,
    )
    return EventPublishResponse(
        event_id=event.id,
        event_type=event.event_type,
        idempotency_key=event.idempotency_key,
        idempotent_replay=replayed,
        enqueued_deliveries=0 if replayed else len(event.deliveries),
        deliveries=[DeliveryResponse.model_validate(d) for d in event.deliveries],
    )


@app.get("/deliveries/{delivery_id}", response_model=DeliveryResponse, tags=["deliveries"])
def get_delivery(delivery_id: str, db: DbDep):
    """Inspect a delivery's current status and every HTTP attempt made so far."""
    delivery = services.get_delivery(db, delivery_id)
    if delivery is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Delivery not found")
    return delivery


@app.get("/dlq", response_model=list[DeliveryResponse], tags=["dlq"])
def list_dlq(
    db: DbDep,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
):
    """List failed deliveries parked in the Dead-Letter Queue."""
    return services.list_dlq_deliveries(db, limit=limit)


@app.post("/dlq/{delivery_id}/replay", response_model=DeliveryResponse, tags=["dlq"])
def replay_dlq(delivery_id: str, db: DbDep, queue: QueueDep):
    """Re-enqueue a Dead-Letter Queue delivery for fresh delivery attempts."""
    try:
        delivery = services.replay_dlq_delivery(db, queue, delivery_id)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc)) from exc
    if delivery is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Delivery not found")
    return delivery
