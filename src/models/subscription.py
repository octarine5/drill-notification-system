"""Subscription models — maps users to events and channels they care about."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone

from pydantic import BaseModel, Field

from src.models.event import EventType
from src.models.notification import NotificationChannel


class Subscription(BaseModel):
    subscription_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    user_id: str
    event_type: EventType
    channels: list[NotificationChannel] = Field(default_factory=list)
    enabled: bool = True
    quiet_hours_start: int | None = None  # hour 0-23
    quiet_hours_end: int | None = None
    timezone: str = "UTC"
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))

    def is_channel_enabled(self, channel: NotificationChannel) -> bool:
        return self.enabled and channel in self.channels
