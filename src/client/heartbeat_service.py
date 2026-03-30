"""Heartbeat service — tracks client liveness via periodic pings.

Clients send heartbeats every N seconds. If no heartbeat is received
within the timeout window, the client is considered offline.
"""

from __future__ import annotations

import logging
import time
import threading

logger = logging.getLogger(__name__)

DEFAULT_HEARTBEAT_TIMEOUT = 30  # seconds


class HeartbeatService:
    def __init__(self, timeout_seconds: int = DEFAULT_HEARTBEAT_TIMEOUT) -> None:
        self._timeout = timeout_seconds
        self._last_heartbeat: dict[str, float] = {}  # user_id → monotonic timestamp
        self._lock = threading.Lock()

    def record_heartbeat(self, user_id: str) -> None:
        with self._lock:
            self._last_heartbeat[user_id] = time.monotonic()

    def is_alive(self, user_id: str) -> bool:
        with self._lock:
            last = self._last_heartbeat.get(user_id)
            if last is None:
                return False
            return (time.monotonic() - last) < self._timeout

    def get_stale_users(self) -> list[str]:
        """Return user_ids that have missed their heartbeat window."""
        now = time.monotonic()
        with self._lock:
            return [
                uid for uid, ts in self._last_heartbeat.items()
                if (now - ts) >= self._timeout
            ]

    def remove(self, user_id: str) -> None:
        with self._lock:
            self._last_heartbeat.pop(user_id, None)

    @property
    def active_count(self) -> int:
        now = time.monotonic()
        with self._lock:
            return sum(1 for ts in self._last_heartbeat.values() if (now - ts) < self._timeout)
