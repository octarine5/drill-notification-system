"""Offline message store — persists notifications for offline users.

When a user comes back online, they can pull their pending notifications.
Messages have a TTL — old notifications are dropped after expiry.
"""

from __future__ import annotations

import logging
import time
import threading
from collections import defaultdict

from src.models.notification import Notification

logger = logging.getLogger(__name__)

DEFAULT_MESSAGE_TTL = 7 * 24 * 3600  # 7 days
DEFAULT_MAX_PER_USER = 500


class OfflineMessageStore:
    def __init__(
        self,
        ttl_seconds: int = DEFAULT_MESSAGE_TTL,
        max_per_user: int = DEFAULT_MAX_PER_USER,
    ) -> None:
        self._ttl = ttl_seconds
        self._max_per_user = max_per_user
        # user_id → [(expiry_time, notification)]
        self._store: dict[str, list[tuple[float, Notification]]] = defaultdict(list)
        self._lock = threading.Lock()
        self._stored_count = 0
        self._pulled_count = 0
        self._expired_count = 0

    def store(self, notification: Notification) -> None:
        expiry = time.monotonic() + self._ttl
        with self._lock:
            user_msgs = self._store[notification.user_id]
            user_msgs.append((expiry, notification))
            # Enforce per-user cap (drop oldest)
            if len(user_msgs) > self._max_per_user:
                dropped = len(user_msgs) - self._max_per_user
                self._store[notification.user_id] = user_msgs[dropped:]
                self._expired_count += dropped
            self._stored_count += 1

        logger.info(
            "Offline store: saved notification %s for user %s (total=%d)",
            notification.notification_id,
            notification.user_id,
            len(self._store[notification.user_id]),
        )

    def pull(self, user_id: str, limit: int = 50) -> list[Notification]:
        """Pull pending notifications for a user (called when they come online)."""
        now = time.monotonic()
        with self._lock:
            entries = self._store.get(user_id, [])
            # Filter expired
            valid = [(exp, n) for exp, n in entries if exp > now]
            expired = len(entries) - len(valid)
            self._expired_count += expired

            # Return up to limit, remove pulled messages
            to_return = valid[:limit]
            remaining = valid[limit:]
            self._store[user_id] = remaining
            self._pulled_count += len(to_return)

        return [n for _, n in to_return]

    def pending_count(self, user_id: str) -> int:
        now = time.monotonic()
        entries = self._store.get(user_id, [])
        return sum(1 for exp, _ in entries if exp > now)

    @property
    def stats(self) -> dict[str, int]:
        total_messages = sum(len(v) for v in self._store.values())
        return {
            "stored": self._stored_count,
            "pulled": self._pulled_count,
            "expired": self._expired_count,
            "total_pending": total_messages,
            "users_with_pending": len(self._store),
        }
