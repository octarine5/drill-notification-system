"""User device models — tracks devices for push notification delivery."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum

from pydantic import BaseModel, Field


class DeviceType(str, Enum):
    IOS = "ios"
    ANDROID = "android"
    WEB = "web"


class UserDevice(BaseModel):
    device_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    user_id: str
    device_type: DeviceType
    push_token: str = ""
    is_active: bool = True
    last_seen_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
