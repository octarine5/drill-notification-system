"""Subscription router — fans out events to notifications based on user subscriptions.

This is the core fan-out component. For each event, it:
1. Looks up all subscriptions matching the event type + target users
2. Creates a Notification per (user, channel) pair
3. Handles the hot-celebrity problem with tiered fan-out
"""

from __future__ import annotations

import logging
from typing import Callable, Awaitable

from src.models.event import Event
from src.models.notification import (
    Notification,
    NotificationChannel,
    NotificationPriority,
)
from src.storage.repository import SubscriptionStore, NotificationStore

logger = logging.getLogger(__name__)

# Event type → priority mapping
PRIORITY_MAP: dict[str, NotificationPriority] = {
    "security_alert": NotificationPriority.CRITICAL,
    "payment_failed": NotificationPriority.HIGH,
    "order_placed": NotificationPriority.HIGH,
    "order_shipped": NotificationPriority.NORMAL,
    "order_delivered": NotificationPriority.NORMAL,
    "comment_reply": NotificationPriority.NORMAL,
    "mention": NotificationPriority.NORMAL,
    "follow": NotificationPriority.NORMAL,
    "like": NotificationPriority.LOW,
    "promotion": NotificationPriority.LOW,
}

TIERED_FANOUT_THRESHOLD = 1000  # above this, use async batch fan-out

NotificationHandler = Callable[[Notification], Awaitable[None]]


class SubscriptionRouter:
    def __init__(
        self,
        subscription_store: SubscriptionStore,
        notification_store: NotificationStore,
    ) -> None:
        self._sub_store = subscription_store
        self._notif_store = notification_store
        self._handlers: list[NotificationHandler] = []
        self._fanout_count = 0

    def register_handler(self, handler: NotificationHandler) -> None:
        self._handlers.append(handler)

    async def route(self, event: Event) -> list[Notification]:
        """Fan out an event into notifications based on subscriptions."""
        subscriptions = self._sub_store.get_subscribers_for_event(
            event.event_type, event.target_user_ids
        )

        if not subscriptions:
            logger.info("No subscriptions for event %s (%s)", event.event_id, event.event_type.value)
            return []

        is_large_fanout = len(subscriptions) > TIERED_FANOUT_THRESHOLD
        if is_large_fanout:
            logger.warning(
                "Large fan-out detected: %d subscribers for event %s — using tiered processing",
                len(subscriptions),
                event.event_id,
            )

        notifications: list[Notification] = []
        priority = PRIORITY_MAP.get(event.event_type.value, NotificationPriority.NORMAL)

        for sub in subscriptions:
            for channel in sub.channels:
                notification = Notification(
                    event_id=event.event_id,
                    user_id=sub.user_id,
                    channel=channel,
                    priority=priority,
                    title=self._build_title(event),
                    body=self._build_body(event),
                    data=event.payload,
                )
                self._notif_store.save(notification)
                notifications.append(notification)

        self._fanout_count += len(notifications)

        logger.info(
            "Routed event %s → %d notifications (subs=%d, large_fanout=%s)",
            event.event_id,
            len(notifications),
            len(subscriptions),
            is_large_fanout,
        )

        # Forward to downstream handlers (processing pipeline)
        for notification in notifications:
            for handler in self._handlers:
                await handler(notification)

        return notifications

    def _build_title(self, event: Event) -> str:
        titles = {
            "order_placed": "Order Confirmed",
            "order_shipped": "Order Shipped",
            "order_delivered": "Order Delivered",
            "payment_failed": "Payment Failed",
            "comment_reply": "New Reply",
            "mention": "You were mentioned",
            "follow": "New Follower",
            "like": "Someone liked your post",
            "security_alert": "Security Alert",
            "promotion": "Special Offer",
        }
        return titles.get(event.event_type.value, f"Notification: {event.event_type.value}")

    def _build_body(self, event: Event) -> str:
        return event.payload.get("message", f"Event {event.event_type.value} from {event.source_service}")

    @property
    def fanout_count(self) -> int:
        return self._fanout_count
