"""Pydantic schemas for request validation and API responses."""

from datetime import datetime
from typing import Any

from pydantic import AnyHttpUrl, BaseModel, ConfigDict, Field


class EndpointCreate(BaseModel):
    """Request body to register a new webhook endpoint."""

    url: AnyHttpUrl
    description: str = Field(default="", max_length=255)
    event_types: list[str] = Field(
        default_factory=list,
        description="Event types to subscribe to (empty list means subscribe to all events).",
    )


class EndpointResponse(BaseModel):
    """Public view of a registered webhook endpoint (secret omitted after creation)."""

    id: str
    url: str
    description: str
    event_types: list[str]
    is_active: bool
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class EndpointCreatedResponse(EndpointResponse):
    """Response returned once on creation, including the generated signing secret."""

    secret: str


class EventPublish(BaseModel):
    """Request body to publish an event to matching webhook endpoints."""

    event_type: str = Field(..., min_length=1, max_length=128, examples=["order.paid"])
    payload: dict[str, Any] = Field(..., examples=[{"order_id": "ord_123", "amount_cents": 4900}])


class DeliveryAttemptResponse(BaseModel):
    """Audit details for one HTTP delivery attempt."""

    id: str
    attempt_number: int
    response_status: int | None
    response_body: str | None
    error_message: str | None
    latency_ms: int | None
    created_at: datetime

    model_config = ConfigDict(from_attributes=True)


class DeliveryResponse(BaseModel):
    """Status and retry metadata for a webhook delivery."""

    id: str
    event_id: str
    endpoint_id: str
    status: str
    attempt_count: int
    max_attempts: int
    next_retry_at: datetime | None
    last_error: str | None
    delivered_at: datetime | None
    dlq_at: datetime | None
    created_at: datetime
    attempts: list[DeliveryAttemptResponse] = Field(default_factory=list)

    model_config = ConfigDict(from_attributes=True)


class EventPublishResponse(BaseModel):
    """Response when an event is accepted or replayed via idempotency key."""

    event_id: str
    event_type: str
    idempotency_key: str | None
    idempotent_replay: bool
    enqueued_deliveries: int
    deliveries: list[DeliveryResponse]
