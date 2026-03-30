"""WebSocket adapter — real-time in-app delivery for online users."""

from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict

from src.models.notification import Notification
from src.delivery.channel_worker import ChannelWorker, DeliveryResult

logger = logging.getLogger(__name__)


class WebSocketAdapter(ChannelWorker):
    """Manages WebSocket connections and delivers notifications to online users."""

    def __init__(self) -> None:
        self._connections: dict[str, list] = defaultdict(list)  # user_id → [websocket]
        self._sent = 0
        self._failed = 0
        self._offline_count = 0

    def register_connection(self, user_id: str, ws: object) -> None:
        self._connections[user_id].append(ws)
        logger.info("WebSocket connected: user=%s (total=%d)", user_id, len(self._connections[user_id]))

    def remove_connection(self, user_id: str, ws: object) -> None:
        if user_id in self._connections:
            self._connections[user_id] = [c for c in self._connections[user_id] if c is not ws]
            if not self._connections[user_id]:
                del self._connections[user_id]

    def is_online(self, user_id: str) -> bool:
        return bool(self._connections.get(user_id))

    async def deliver(self, notification: Notification) -> DeliveryResult:
        start = time.monotonic()

        if not self.is_online(notification.user_id):
            self._offline_count += 1
            return DeliveryResult(
                success=False,
                error_message="User offline — no WebSocket connection",
                latency_ms=(time.monotonic() - start) * 1000,
            )

        # Simulate WebSocket send
        await asyncio.sleep(0.005)  # ~5ms for local WS delivery
        latency = (time.monotonic() - start) * 1000

        self._sent += 1
        logger.info(
            "WebSocket delivered: %s to user %s (latency=%.1fms)",
            notification.notification_id,
            notification.user_id,
            latency,
        )
        return DeliveryResult(
            success=True,
            provider_response="ws_delivered",
            latency_ms=latency,
        )

    def channel_name(self) -> str:
        return "websocket"

    @property
    def stats(self) -> dict[str, int]:
        return {
            "sent": self._sent,
            "failed": self._failed,
            "offline_skipped": self._offline_count,
            "active_connections": sum(len(v) for v in self._connections.values()),
        }
