"""Deduplication — prevents duplicate notifications using idempotency keys.

Uses a TTL-based cache (Redis in production). The idempotency key is
event_id + user_id + channel, ensuring each event generates at most
one notification per user per channel.
"""

from __future__ import annotations

import time
import threading
import logging

from src.models.notification import Notification

logger = logging.getLogger(__name__)

DEFAULT_TTL_SECONDS = 3600  # 1 hour dedup window


class Deduplicator:
    def __init__(self, ttl_seconds: int = DEFAULT_TTL_SECONDS) -> None:
        self._seen: dict[str, float] = {}  # key → expiry timestamp
        self._ttl = ttl_seconds
        self._lock = threading.Lock()
        self._dedup_count = 0
        self._pass_count = 0

    def is_duplicate(self, notification: Notification) -> bool:
        """Check if this notification has already been processed."""
        key = notification.idempotency_key
        now = time.monotonic()

        with self._lock:
            # Lazy cleanup of expired entries
            if len(self._seen) > 10000:
                self._cleanup(now)

            if key in self._seen and self._seen[key] > now:
                self._dedup_count += 1
                logger.info("Deduplicated: key=%s notification=%s", key, notification.notification_id)
                return True

            self._seen[key] = now + self._ttl
            self._pass_count += 1
            return False

    def _cleanup(self, now: float) -> None:
        expired = [k for k, v in self._seen.items() if v <= now]
        for k in expired:
            del self._seen[k]
        if expired:
            logger.debug("Dedup cleanup: removed %d expired entries", len(expired))

    @property
    def stats(self) -> dict[str, int]:
        return {
            "deduplicated": self._dedup_count,
            "passed": self._pass_count,
            "cache_size": len(self._seen),
        }
