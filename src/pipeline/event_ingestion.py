"""Event ingestion — validates and persists incoming events, then publishes to queue."""

from __future__ import annotations

import logging
from datetime import datetime, timezone

from src.models.event import Event
from src.storage.repository import EventStore

logger = logging.getLogger(__name__)


class EventIngestionService:
    def __init__(self, event_store: EventStore, publisher: EventPublisher | None = None) -> None:
        self._event_store = event_store
        self._publisher = publisher
        self._ingested_count = 0

    async def ingest(self, event: Event) -> Event:
        """Validate, persist, and publish an event."""
        self._validate(event)
        self._event_store.save(event)
        self._ingested_count += 1
        logger.info(
            "Event ingested: %s type=%s targets=%d",
            event.event_id,
            event.event_type.value,
            len(event.target_user_ids),
        )
        if self._publisher:
            await self._publisher.publish(event)
        return event

    def _validate(self, event: Event) -> None:
        if not event.event_type:
            raise ValueError("event_type is required")
        if not event.user_id:
            raise ValueError("user_id (originator) is required")

    @property
    def ingested_count(self) -> int:
        return self._ingested_count


# forward reference resolution
from src.pipeline.event_publisher import EventPublisher  # noqa: E402
