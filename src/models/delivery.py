"""Delivery tracking — records every attempt and final status."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum

from pydantic import BaseModel, Field


class DeliveryStatus(str, Enum):
    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    SUCCESS = "success"
    FAILED = "failed"
    RETRYING = "retrying"
    DLQ = "dlq"


class DeliveryRecord(BaseModel):
    delivery_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    notification_id: str
    channel: str
    status: DeliveryStatus = DeliveryStatus.PENDING
    attempt_number: int = 1
    provider_response: str = ""
    error_message: str = ""
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    completed_at: datetime | None = None
    next_retry_at: datetime | None = None
    latency_ms: float | None = None
