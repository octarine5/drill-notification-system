"""Unit tests for data models."""

import pytest
from src.models.event import Event, EventType
from src.models.notification import (
    Notification,
    NotificationChannel,
    NotificationPriority,
    NotificationStatus,
)
from src.models.subscription import Subscription
from src.models.delivery import DeliveryRecord, DeliveryStatus
from src.models.user import UserDevice, DeviceType


def test_event_creation():
    event = Event(
        event_type=EventType.ORDER_PLACED,
        source_service="order-service",
        user_id="user-1",
        target_user_ids=["user-2", "user-3"],
        payload={"order_id": "ORD-123"},
    )
    assert event.event_id
    assert event.event_type == EventType.ORDER_PLACED
    assert len(event.target_user_ids) == 2
    assert event.get_partition_key() == "user-1"


def test_event_custom_partition_key():
    event = Event(
        event_type=EventType.LIKE,
        source_service="social",
        user_id="user-1",
        partition_key="custom-key",
    )
    assert event.get_partition_key() == "custom-key"


def test_notification_idempotency_key():
    notif = Notification(
        event_id="evt-1",
        user_id="user-1",
        channel=NotificationChannel.PUSH,
    )
    assert notif.idempotency_key == "evt-1:user-1:push"


def test_notification_can_retry():
    notif = Notification(
        event_id="evt-1",
        user_id="user-1",
        channel=NotificationChannel.PUSH,
        max_attempts=3,
    )
    assert notif.can_retry  # attempt_count=0 < 3
    notif.attempt_count = 3
    assert not notif.can_retry


def test_subscription_channel_enabled():
    sub = Subscription(
        user_id="user-1",
        event_type=EventType.ORDER_PLACED,
        channels=[NotificationChannel.PUSH, NotificationChannel.EMAIL],
    )
    assert sub.is_channel_enabled(NotificationChannel.PUSH)
    assert not sub.is_channel_enabled(NotificationChannel.SMS)
    sub.enabled = False
    assert not sub.is_channel_enabled(NotificationChannel.PUSH)


def test_user_device():
    device = UserDevice(
        user_id="user-1",
        device_type=DeviceType.IOS,
        push_token="token-abc",
    )
    assert device.is_active
    assert device.device_type == DeviceType.IOS
