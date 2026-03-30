"""Priority queue manager — separate queues per priority level.

CRITICAL → processed immediately, no batching
HIGH     → processed within seconds
NORMAL   → standard processing
LOW      → may be aggregated/delayed
"""

from __future__ import annotations

import heapq
import logging
import threading
from dataclasses import dataclass, field

from src.models.notification import Notification, NotificationPriority

logger = logging.getLogger(__name__)

PRIORITY_ORDER = {
    NotificationPriority.CRITICAL: 0,
    NotificationPriority.HIGH: 1,
    NotificationPriority.NORMAL: 2,
    NotificationPriority.LOW: 3,
}


@dataclass(order=True)
class PriorityItem:
    priority: int
    sequence: int = field(compare=True)
    notification: Notification = field(compare=False)


class PriorityQueueManager:
    def __init__(self) -> None:
        self._heap: list[PriorityItem] = []
        self._sequence = 0
        self._lock = threading.Lock()
        self._enqueued = 0
        self._dequeued = 0

    def enqueue(self, notification: Notification) -> None:
        priority_val = PRIORITY_ORDER.get(notification.priority, 2)
        with self._lock:
            self._sequence += 1
            heapq.heappush(
                self._heap,
                PriorityItem(
                    priority=priority_val,
                    sequence=self._sequence,
                    notification=notification,
                ),
            )
            self._enqueued += 1

    def dequeue(self) -> Notification | None:
        with self._lock:
            if self._heap:
                item = heapq.heappop(self._heap)
                self._dequeued += 1
                return item.notification
        return None

    def dequeue_batch(self, max_size: int = 100) -> list[Notification]:
        results: list[Notification] = []
        with self._lock:
            while self._heap and len(results) < max_size:
                item = heapq.heappop(self._heap)
                results.append(item.notification)
                self._dequeued += 1
        return results

    @property
    def size(self) -> int:
        return len(self._heap)

    @property
    def stats(self) -> dict[str, int]:
        return {
            "enqueued": self._enqueued,
            "dequeued": self._dequeued,
            "pending": self.size,
        }
