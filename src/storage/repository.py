"""In-memory repositories — interface-compatible with production DB backends.

In production, these would be backed by PostgreSQL/DynamoDB.
The in-memory implementation enables full pipeline testing without infrastructure.
"""

from __future__ import annotations

import threading
from collections import defaultdict

from src.models.event import Event
from src.models.notification import Notification, NotificationStatus
from src.models.subscription import Subscription
from src.models.delivery import DeliveryRecord
from src.models.user import UserDevice
from src.models.event import EventType


class EventStore:
    def __init__(self) -> None:
        self._events: dict[str, Event] = {}
        self._lock = threading.Lock()

    def save(self, event: Event) -> None:
        with self._lock:
            self._events[event.event_id] = event

    def get(self, event_id: str) -> Event | None:
        return self._events.get(event_id)

    def list_all(self) -> list[Event]:
        return list(self._events.values())

    def count(self) -> int:
        return len(self._events)


class SubscriptionStore:
    def __init__(self) -> None:
        self._by_user: dict[str, list[Subscription]] = defaultdict(list)
        self._by_event_type: dict[EventType, list[Subscription]] = defaultdict(list)
        self._lock = threading.Lock()

    def save(self, subscription: Subscription) -> None:
        with self._lock:
            self._by_user[subscription.user_id].append(subscription)
            self._by_event_type[subscription.event_type].append(subscription)

    def get_by_user(self, user_id: str) -> list[Subscription]:
        return self._by_user.get(user_id, [])

    def get_by_event_type(self, event_type: EventType) -> list[Subscription]:
        return [s for s in self._by_event_type.get(event_type, []) if s.enabled]

    def get_subscribers_for_event(self, event_type: EventType, target_user_ids: list[str]) -> list[Subscription]:
        """Get subscriptions for specific users who should receive this event type."""
        if not target_user_ids:
            return self.get_by_event_type(event_type)
        return [
            s for s in self.get_by_event_type(event_type)
            if s.user_id in set(target_user_ids)
        ]

    def delete(self, user_id: str, event_type: EventType) -> bool:
        with self._lock:
            self._by_user[user_id] = [
                s for s in self._by_user[user_id] if s.event_type != event_type
            ]
            self._by_event_type[event_type] = [
                s for s in self._by_event_type[event_type] if s.user_id != user_id
            ]
            return True


class NotificationStore:
    def __init__(self) -> None:
        self._notifications: dict[str, Notification] = {}
        self._by_user: dict[str, list[str]] = defaultdict(list)
        self._lock = threading.Lock()

    def save(self, notification: Notification) -> None:
        with self._lock:
            self._notifications[notification.notification_id] = notification
            self._by_user[notification.user_id].append(notification.notification_id)

    def get(self, notification_id: str) -> Notification | None:
        return self._notifications.get(notification_id)

    def get_by_user(self, user_id: str, limit: int = 50) -> list[Notification]:
        ids = self._by_user.get(user_id, [])[-limit:]
        return [self._notifications[nid] for nid in ids if nid in self._notifications]

    def update_status(self, notification_id: str, status: NotificationStatus) -> bool:
        n = self._notifications.get(notification_id)
        if n:
            n.status = status
            return True
        return False

    def get_pending(self, limit: int = 100) -> list[Notification]:
        return [
            n for n in self._notifications.values()
            if n.status == NotificationStatus.PENDING
        ][:limit]

    def count(self) -> int:
        return len(self._notifications)

    def count_by_status(self) -> dict[str, int]:
        counts: dict[str, int] = defaultdict(int)
        for n in self._notifications.values():
            counts[n.status.value] += 1
        return dict(counts)


class DeliveryStore:
    def __init__(self) -> None:
        self._records: dict[str, DeliveryRecord] = {}
        self._by_notification: dict[str, list[str]] = defaultdict(list)
        self._lock = threading.Lock()

    def save(self, record: DeliveryRecord) -> None:
        with self._lock:
            self._records[record.delivery_id] = record
            self._by_notification[record.notification_id].append(record.delivery_id)

    def get(self, delivery_id: str) -> DeliveryRecord | None:
        return self._records.get(delivery_id)

    def get_by_notification(self, notification_id: str) -> list[DeliveryRecord]:
        ids = self._by_notification.get(notification_id, [])
        return [self._records[did] for did in ids if did in self._records]

    def count(self) -> int:
        return len(self._records)


class DeviceStore:
    def __init__(self) -> None:
        self._devices: dict[str, UserDevice] = {}
        self._by_user: dict[str, list[str]] = defaultdict(list)
        self._lock = threading.Lock()

    def save(self, device: UserDevice) -> None:
        with self._lock:
            self._devices[device.device_id] = device
            self._by_user[device.user_id].append(device.device_id)

    def get_by_user(self, user_id: str) -> list[UserDevice]:
        ids = self._by_user.get(user_id, [])
        return [self._devices[did] for did in ids if did in self._devices and self._devices[did].is_active]

    def deactivate(self, device_id: str) -> bool:
        d = self._devices.get(device_id)
        if d:
            d.is_active = False
            return True
        return False
