"""Push notification adapter — APNs / FCM mock implementation."""

from __future__ import annotations

import asyncio
import logging
import random
import time

from src.models.notification import Notification
from src.delivery.channel_worker import ChannelWorker, DeliveryResult

logger = logging.getLogger(__name__)

SIMULATED_FAILURE_RATE = 0.05  # 5% failure rate for testing


class PushAdapter(ChannelWorker):
    def __init__(self, failure_rate: float = SIMULATED_FAILURE_RATE) -> None:
        self._failure_rate = failure_rate
        self._sent = 0
        self._failed = 0

    async def deliver(self, notification: Notification) -> DeliveryResult:
        start = time.monotonic()
        # Simulate network latency (20-100ms)
        await asyncio.sleep(random.uniform(0.02, 0.1))
        latency = (time.monotonic() - start) * 1000

        if random.random() < self._failure_rate:
            self._failed += 1
            logger.warning("Push delivery failed: %s", notification.notification_id)
            return DeliveryResult(
                success=False,
                error_message="Simulated APNs/FCM delivery failure",
                latency_ms=latency,
            )

        self._sent += 1
        logger.info("Push delivered: %s to user %s", notification.notification_id, notification.user_id)
        return DeliveryResult(
            success=True,
            provider_response=f"apns_id={notification.notification_id[:8]}",
            latency_ms=latency,
        )

    def channel_name(self) -> str:
        return "push"

    @property
    def stats(self) -> dict[str, int]:
        return {"sent": self._sent, "failed": self._failed}
