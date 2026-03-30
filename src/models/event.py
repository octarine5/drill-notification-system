"""Event models — represents upstream events that trigger notifications."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class EventType(str, Enum):
    USER_SIGNUP = "user_signup"
    ORDER_PLACED = "order_placed"
    ORDER_SHIPPED = "order_shipped"
    ORDER_DELIVERED = "order_delivered"
    PAYMENT_RECEIVED = "payment_received"
    PAYMENT_FAILED = "payment_failed"
    COMMENT_REPLY = "comment_reply"
    MENTION = "mention"
    FOLLOW = "follow"
    LIKE = "like"
    SYSTEM_ALERT = "system_alert"
    SECURITY_ALERT = "security_alert"
    PROMOTION = "promotion"


class Event(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: EventType
    source_service: str
    user_id: str  # originator of the event
    target_user_ids: list[str] = Field(default_factory=list)  # who should be notified
    payload: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    partition_key: str | None = None  # for Kafka partitioning

    def get_partition_key(self) -> str:
        """Partition by target user for ordering guarantees per user."""
        return self.partition_key or self.user_id
