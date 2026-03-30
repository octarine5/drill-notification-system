"""Notification models — the processed notification ready for delivery."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum

from pydantic import BaseModel, Field


class NotificationChannel(str, Enum):
    PUSH = "push"
    SMS = "sms"
    EMAIL = "email"
    WEBSOCKET = "websocket"
    IN_APP = "in_app"


class NotificationPriority(str, Enum):
    CRITICAL = "critical"  # security alerts — bypass rate limits
    HIGH = "high"          # payment failures, order updates
    NORMAL = "normal"      # social interactions
    LOW = "low"            # promotions, digests


class NotificationStatus(str, Enum):
    PENDING = "pending"
    RATE_LIMITED = "rate_limited"
    DEDUPLICATED = "deduplicated"
    AGGREGATED = "aggregated"
    SENT = "sent"
    DELIVERED = "delivered"
    READ = "read"
    FAILED = "failed"
    DLQ = "dlq"


class Notification(BaseModel):
    notification_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_id: str
    user_id: str  # recipient
    channel: NotificationChannel
    priority: NotificationPriority = NotificationPriority.NORMAL
    title: str = ""
    body: str = ""
    data: dict = Field(default_factory=dict)
    status: NotificationStatus = NotificationStatus.PENDING
    idempotency_key: str = ""  # event_id + user_id + channel for dedup
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    scheduled_at: datetime | None = None  # for quiet-hours deferral
    attempt_count: int = 0
    max_attempts: int = 3

    def model_post_init(self, __context: object) -> None:
        if not self.idempotency_key:
            self.idempotency_key = f"{self.event_id}:{self.user_id}:{self.channel.value}"

    @property
    def can_retry(self) -> bool:
        return self.attempt_count < self.max_attempts
