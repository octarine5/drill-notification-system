"""Token-bucket rate limiter — per-user, per-channel rate limiting.

CRITICAL priority notifications bypass rate limits (security alerts).
"""

from __future__ import annotations

import time
import threading
import logging
from dataclasses import dataclass, field

from src.models.notification import Notification, NotificationPriority

logger = logging.getLogger(__name__)


@dataclass
class TokenBucket:
    capacity: int
    refill_rate: float  # tokens per second
    tokens: float = 0.0
    last_refill: float = field(default_factory=time.monotonic)

    def try_consume(self, count: int = 1) -> bool:
        now = time.monotonic()
        elapsed = now - self.last_refill
        self.tokens = min(self.capacity, self.tokens + elapsed * self.refill_rate)
        self.last_refill = now

        if self.tokens >= count:
            self.tokens -= count
            return True
        return False


class RateLimiter:
    """Per-user, per-channel token bucket rate limiter."""

    # Default limits per channel per minute
    DEFAULT_LIMITS: dict[str, tuple[int, float]] = {
        "push": (30, 0.5),       # 30 capacity, 0.5/sec refill
        "sms": (5, 0.08),        # 5 capacity, ~5/min refill
        "email": (10, 0.17),     # 10 capacity, ~10/min refill
        "websocket": (60, 1.0),  # 60 capacity, 1/sec refill
        "in_app": (60, 1.0),
    }

    def __init__(self) -> None:
        self._buckets: dict[str, TokenBucket] = {}
        self._lock = threading.Lock()
        self._limited_count = 0
        self._passed_count = 0

    def _get_bucket_key(self, user_id: str, channel: str) -> str:
        return f"{user_id}:{channel}"

    def check(self, notification: Notification) -> bool:
        """Returns True if notification is allowed, False if rate-limited.

        CRITICAL priority always passes.
        """
        if notification.priority == NotificationPriority.CRITICAL:
            self._passed_count += 1
            return True

        key = self._get_bucket_key(notification.user_id, notification.channel.value)

        with self._lock:
            if key not in self._buckets:
                capacity, refill = self.DEFAULT_LIMITS.get(
                    notification.channel.value, (30, 0.5)
                )
                self._buckets[key] = TokenBucket(
                    capacity=capacity,
                    refill_rate=refill,
                    tokens=capacity,  # start full
                )

            allowed = self._buckets[key].try_consume()

        if allowed:
            self._passed_count += 1
        else:
            self._limited_count += 1
            logger.warning(
                "Rate limited: user=%s channel=%s notification=%s",
                notification.user_id,
                notification.channel.value,
                notification.notification_id,
            )

        return allowed

    @property
    def stats(self) -> dict[str, int]:
        return {
            "passed": self._passed_count,
            "limited": self._limited_count,
        }
