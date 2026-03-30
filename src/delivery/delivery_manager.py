"""Delivery manager — routes notifications to channel workers with retry and DLQ.

Implements exponential backoff retry and dead-letter queue for failed deliveries.
Tracks delivery status for every attempt.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from collections import defaultdict

from src.models.notification import Notification, NotificationStatus, NotificationChannel
from src.models.delivery import DeliveryRecord, DeliveryStatus
from src.storage.repository import NotificationStore, DeliveryStore
from src.delivery.channel_worker import ChannelWorker

logger = logging.getLogger(__name__)

BASE_RETRY_DELAY = 1.0  # seconds
MAX_RETRY_DELAY = 60.0


class DeliveryManager:
    def __init__(
        self,
        notification_store: NotificationStore,
        delivery_store: DeliveryStore,
    ) -> None:
        self._notif_store = notification_store
        self._delivery_store = delivery_store
        self._workers: dict[str, ChannelWorker] = {}
        self._dlq: list[Notification] = []
        self._retry_queue: list[tuple[float, Notification]] = []  # (retry_at, notification)

    def register_worker(self, channel: str, worker: ChannelWorker) -> None:
        self._workers[channel] = worker

    async def deliver(self, notification: Notification) -> DeliveryRecord:
        """Deliver notification via the appropriate channel worker."""
        channel = notification.channel.value
        worker = self._workers.get(channel)

        if not worker:
            logger.error("No worker registered for channel: %s", channel)
            record = DeliveryRecord(
                notification_id=notification.notification_id,
                channel=channel,
                status=DeliveryStatus.FAILED,
                error_message=f"No worker for channel: {channel}",
            )
            self._delivery_store.save(record)
            return record

        notification.attempt_count += 1
        result = await worker.deliver(notification)

        record = DeliveryRecord(
            notification_id=notification.notification_id,
            channel=channel,
            status=DeliveryStatus.SUCCESS if result.success else DeliveryStatus.FAILED,
            attempt_number=notification.attempt_count,
            provider_response=result.provider_response,
            error_message=result.error_message,
            latency_ms=result.latency_ms,
            completed_at=datetime.now(timezone.utc) if result.success else None,
        )
        self._delivery_store.save(record)

        if result.success:
            self._notif_store.update_status(
                notification.notification_id, NotificationStatus.SENT
            )
            logger.info(
                "Delivery success: %s via %s (attempt=%d, latency=%.1fms)",
                notification.notification_id,
                channel,
                notification.attempt_count,
                result.latency_ms,
            )
        else:
            await self._handle_failure(notification, record)

        return record

    async def _handle_failure(self, notification: Notification, record: DeliveryRecord) -> None:
        if notification.can_retry:
            delay = min(
                BASE_RETRY_DELAY * (2 ** (notification.attempt_count - 1)),
                MAX_RETRY_DELAY,
            )
            retry_at = time.monotonic() + delay
            self._retry_queue.append((retry_at, notification))
            record.status = DeliveryStatus.RETRYING
            record.next_retry_at = datetime.now(timezone.utc)
            logger.warning(
                "Delivery failed, scheduling retry: %s attempt=%d delay=%.1fs",
                notification.notification_id,
                notification.attempt_count,
                delay,
            )
        else:
            # Exhausted retries → DLQ
            self._dlq.append(notification)
            notification.status = NotificationStatus.DLQ
            self._notif_store.update_status(
                notification.notification_id, NotificationStatus.DLQ
            )
            record.status = DeliveryStatus.DLQ
            logger.error(
                "Delivery exhausted retries → DLQ: %s (attempts=%d)",
                notification.notification_id,
                notification.attempt_count,
            )

    async def process_retries(self) -> int:
        """Process due retries. Returns number of retries attempted."""
        now = time.monotonic()
        due = [(t, n) for t, n in self._retry_queue if t <= now]
        self._retry_queue = [(t, n) for t, n in self._retry_queue if t > now]

        for _, notification in due:
            await self.deliver(notification)
        return len(due)

    @property
    def dlq(self) -> list[Notification]:
        return list(self._dlq)

    @property
    def retry_queue_size(self) -> int:
        return len(self._retry_queue)

    @property
    def stats(self) -> dict:
        worker_stats = {name: w.stats for name, w in self._workers.items()}
        return {
            "workers": worker_stats,
            "dlq_size": len(self._dlq),
            "retry_queue_size": self.retry_queue_size,
            "total_deliveries": self._delivery_store.count(),
        }
