"""Notification aggregator — batches low-priority notifications into digests.

Instead of sending 50 individual "like" notifications, aggregate them into
"You received 50 likes in the last 5 minutes."

Only aggregates LOW priority notifications. CRITICAL/HIGH are never delayed.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from collections import defaultdict

from src.models.notification import Notification, NotificationPriority, NotificationStatus

logger = logging.getLogger(__name__)

DEFAULT_WINDOW_SECONDS = 300  # 5-minute aggregation window
DEFAULT_THRESHOLD = 3  # aggregate if ≥ 3 notifications in window


class NotificationAggregator:
    def __init__(
        self,
        window_seconds: int = DEFAULT_WINDOW_SECONDS,
        threshold: int = DEFAULT_THRESHOLD,
    ) -> None:
        self._window = window_seconds
        self._threshold = threshold
        # key = (user_id, channel, event_type_prefix) → list of notifications
        self._buffer: dict[str, list[Notification]] = defaultdict(list)
        self._lock = threading.Lock()
        self._aggregated_count = 0
        self._pass_through_count = 0

    def _agg_key(self, notification: Notification) -> str:
        # Group by user + channel + event type prefix (e.g., all "like" events together)
        event_type = notification.data.get("event_type", "unknown")
        return f"{notification.user_id}:{notification.channel.value}:{event_type}"

    def should_aggregate(self, notification: Notification) -> bool:
        """Returns True if notification should be held for aggregation."""
        if notification.priority in (NotificationPriority.CRITICAL, NotificationPriority.HIGH):
            self._pass_through_count += 1
            return False
        return notification.priority == NotificationPriority.LOW

    def add(self, notification: Notification) -> Notification | None:
        """Add notification to aggregation buffer.

        Returns an aggregated notification if threshold is met, else None.
        """
        key = self._agg_key(notification)

        with self._lock:
            self._buffer[key].append(notification)
            buffered = self._buffer[key]

            if len(buffered) >= self._threshold:
                aggregated = self._create_digest(buffered)
                self._buffer[key] = []
                self._aggregated_count += len(buffered)
                return aggregated

        return None

    def flush_all(self) -> list[Notification]:
        """Flush all buffered notifications as digests (called on timer)."""
        results: list[Notification] = []
        with self._lock:
            for key, buffered in list(self._buffer.items()):
                if buffered:
                    if len(buffered) >= 2:
                        results.append(self._create_digest(buffered))
                        self._aggregated_count += len(buffered)
                    else:
                        results.extend(buffered)
                        self._pass_through_count += len(buffered)
                    self._buffer[key] = []
        return results

    def _create_digest(self, notifications: list[Notification]) -> Notification:
        """Merge multiple notifications into a single digest."""
        first = notifications[0]
        count = len(notifications)
        return Notification(
            event_id=first.event_id,
            user_id=first.user_id,
            channel=first.channel,
            priority=first.priority,
            title=f"{first.title} (+{count - 1} more)",
            body=f"You have {count} new notifications",
            data={"aggregated_count": count, "event_type": first.data.get("event_type")},
            status=NotificationStatus.PENDING,
        )

    @property
    def stats(self) -> dict[str, int]:
        buffer_size = sum(len(v) for v in self._buffer.values())
        return {
            "aggregated": self._aggregated_count,
            "pass_through": self._pass_through_count,
            "buffer_size": buffer_size,
        }
