"""Unit tests for storage repositories."""

import pytest
from src.models.event import Event, EventType
from src.models.notification import Notification, NotificationChannel, NotificationStatus
from src.models.subscription import Subscription
from src.storage.repository import (
    EventStore,
    NotificationStore,
    SubscriptionStore,
)


def test_event_store_save_and_get():
    store = EventStore()
    event = Event(event_type=EventType.ORDER_PLACED, source_service="test", user_id="u1")
    store.save(event)
    assert store.get(event.event_id) == event
    assert store.count() == 1


def test_event_store_get_missing():
    store = EventStore()
    assert store.get("nonexistent") is None


def test_subscription_store_routing():
    store = SubscriptionStore()
    sub1 = Subscription(
        user_id="user-1",
        event_type=EventType.ORDER_PLACED,
        channels=[NotificationChannel.PUSH],
    )
    sub2 = Subscription(
        user_id="user-2",
        event_type=EventType.ORDER_PLACED,
        channels=[NotificationChannel.EMAIL],
    )
    sub3 = Subscription(
        user_id="user-1",
        event_type=EventType.LIKE,
        channels=[NotificationChannel.PUSH],
    )
    store.save(sub1)
    store.save(sub2)
    store.save(sub3)

    # All subscribers for ORDER_PLACED
    subs = store.get_by_event_type(EventType.ORDER_PLACED)
    assert len(subs) == 2

    # Specific target users
    subs = store.get_subscribers_for_event(EventType.ORDER_PLACED, ["user-1"])
    assert len(subs) == 1
    assert subs[0].user_id == "user-1"


def test_notification_store_status_tracking():
    store = NotificationStore()
    notif = Notification(
        event_id="evt-1",
        user_id="user-1",
        channel=NotificationChannel.PUSH,
    )
    store.save(notif)
    assert store.count() == 1
    assert store.update_status(notif.notification_id, NotificationStatus.SENT)

    retrieved = store.get(notif.notification_id)
    assert retrieved.status == NotificationStatus.SENT

    by_status = store.count_by_status()
    assert by_status["sent"] == 1
