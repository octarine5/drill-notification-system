"""Notification processor — orchestrates the processing pipeline.

Pipeline stages:
1. Deduplication check (idempotency key)
2. Rate limiting (token bucket per user/channel)
3. Aggregation (batch low-priority into digests)
4. Priority queueing (CRITICAL first)
5. Forward to delivery channel workers
"""

from __future__ import annotations

import logging
from typing import Callable, Awaitable

from src.models.notification import Notification, NotificationStatus
from src.storage.repository import NotificationStore
from src.processing.rate_limiter import RateLimiter
from src.processing.deduplicator import Deduplicator
from src.processing.aggregator import NotificationAggregator
from src.processing.priority_queue import PriorityQueueManager

logger = logging.getLogger(__name__)

DeliveryHandler = Callable[[Notification], Awaitable[None]]


class NotificationProcessor:
    """Processes notifications through the dedup → rate-limit → aggregate → priority pipeline."""

    def __init__(
        self,
        notification_store: NotificationStore,
        rate_limiter: RateLimiter | None = None,
        deduplicator: Deduplicator | None = None,
        aggregator: NotificationAggregator | None = None,
        priority_queue: PriorityQueueManager | None = None,
    ) -> None:
        self._notif_store = notification_store
        self._rate_limiter = rate_limiter or RateLimiter()
        self._deduplicator = deduplicator or Deduplicator()
        self._aggregator = aggregator or NotificationAggregator()
        self._priority_queue = priority_queue or PriorityQueueManager()
        self._delivery_handlers: list[DeliveryHandler] = []
        self._processed = 0
        self._dropped = 0

    def register_delivery_handler(self, handler: DeliveryHandler) -> None:
        self._delivery_handlers.append(handler)

    async def process(self, notification: Notification) -> Notification | None:
        """Run notification through the full processing pipeline."""
        # Stage 1: Deduplication
        if self._deduplicator.is_duplicate(notification):
            notification.status = NotificationStatus.DEDUPLICATED
            self._notif_store.update_status(notification.notification_id, NotificationStatus.DEDUPLICATED)
            self._dropped += 1
            return None

        # Stage 2: Rate limiting
        if not self._rate_limiter.check(notification):
            notification.status = NotificationStatus.RATE_LIMITED
            self._notif_store.update_status(notification.notification_id, NotificationStatus.RATE_LIMITED)
            self._dropped += 1
            return None

        # Stage 3: Aggregation (low-priority only)
        if self._aggregator.should_aggregate(notification):
            notification.data["event_type"] = notification.title  # for grouping
            aggregated = self._aggregator.add(notification)
            if aggregated:
                # Digest is ready — send it through
                notification.status = NotificationStatus.AGGREGATED
                self._notif_store.update_status(notification.notification_id, NotificationStatus.AGGREGATED)
                return await self._enqueue_and_deliver(aggregated)
            else:
                # Buffered, waiting for more
                notification.status = NotificationStatus.AGGREGATED
                self._notif_store.update_status(notification.notification_id, NotificationStatus.AGGREGATED)
                return None

        # Stage 4: Priority queue + delivery
        return await self._enqueue_and_deliver(notification)

    async def _enqueue_and_deliver(self, notification: Notification) -> Notification:
        """Enqueue by priority and deliver to handlers."""
        self._priority_queue.enqueue(notification)
        self._processed += 1

        # Immediately dequeue and deliver (in production, a separate consumer loop)
        ready = self._priority_queue.dequeue()
        if ready:
            for handler in self._delivery_handlers:
                await handler(ready)

        return notification

    async def flush_aggregated(self) -> list[Notification]:
        """Flush aggregated notifications (called on timer)."""
        digests = self._aggregator.flush_all()
        results: list[Notification] = []
        for digest in digests:
            self._notif_store.save(digest)
            result = await self._enqueue_and_deliver(digest)
            results.append(result)
        return results

    @property
    def stats(self) -> dict:
        return {
            "processed": self._processed,
            "dropped": self._dropped,
            "rate_limiter": self._rate_limiter.stats,
            "deduplicator": self._deduplicator.stats,
            "aggregator": self._aggregator.stats,
            "priority_queue": self._priority_queue.stats,
        }
