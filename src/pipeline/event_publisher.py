"""Event publisher — partitioned queue abstraction (Kafka-ready interface).

Simulates a partitioned message queue. In production this would be a Kafka
producer writing to a topic with N partitions, keyed by user_id for ordering.
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from typing import Callable, Awaitable

from src.models.event import Event

logger = logging.getLogger(__name__)

EventHandler = Callable[[Event], Awaitable[None]]


class EventPublisher:
    def __init__(self, num_partitions: int = 16) -> None:
        self._num_partitions = num_partitions
        self._partitions: dict[int, list[Event]] = defaultdict(list)
        self._handlers: list[EventHandler] = []
        self._published_count = 0

    def register_handler(self, handler: EventHandler) -> None:
        """Register a downstream handler (consumer) for published events."""
        self._handlers.append(handler)

    def _get_partition(self, event: Event) -> int:
        """Consistent hash partitioning by user_id for ordering guarantees."""
        key = event.get_partition_key()
        return hash(key) % self._num_partitions

    async def publish(self, event: Event) -> None:
        """Publish event to partitioned queue and notify handlers."""
        partition = self._get_partition(event)
        self._partitions[partition].append(event)
        self._published_count += 1

        logger.info(
            "Event published: %s → partition %d (handlers=%d)",
            event.event_id,
            partition,
            len(self._handlers),
        )

        for handler in self._handlers:
            await handler(event)

    async def publish_batch(self, events: list[Event]) -> None:
        """Publish multiple events — used for bulk ingestion."""
        for event in events:
            await self.publish(event)

    def get_partition_stats(self) -> dict[int, int]:
        return {p: len(events) for p, events in self._partitions.items()}

    @property
    def published_count(self) -> int:
        return self._published_count
