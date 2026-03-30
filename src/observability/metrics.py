"""Metrics collector — aggregates stats from all pipeline stages.

In production, these would be emitted to Prometheus/Datadog/CloudWatch.
"""

from __future__ import annotations

import time
import logging
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)


@dataclass
class PipelineMetrics:
    events_received: int = 0
    events_published: int = 0
    notifications_generated: int = 0
    notifications_deduplicated: int = 0
    notifications_rate_limited: int = 0
    notifications_aggregated: int = 0
    delivery_attempted: int = 0
    delivery_succeeded: int = 0
    delivery_failed: int = 0
    delivery_retried: int = 0
    delivery_dlq: int = 0
    offline_stored: int = 0
    offline_pulled: int = 0
    latency_samples: list[float] = field(default_factory=list)

    @property
    def latency_p50(self) -> float:
        if not self.latency_samples:
            return 0.0
        s = sorted(self.latency_samples)
        return s[len(s) // 2]

    @property
    def latency_p99(self) -> float:
        if not self.latency_samples:
            return 0.0
        s = sorted(self.latency_samples)
        idx = int(len(s) * 0.99)
        return s[min(idx, len(s) - 1)]

    def to_dict(self) -> dict:
        return {
            "events_received": self.events_received,
            "events_published": self.events_published,
            "notifications_generated": self.notifications_generated,
            "notifications_deduplicated": self.notifications_deduplicated,
            "notifications_rate_limited": self.notifications_rate_limited,
            "notifications_aggregated": self.notifications_aggregated,
            "delivery_attempted": self.delivery_attempted,
            "delivery_succeeded": self.delivery_succeeded,
            "delivery_failed": self.delivery_failed,
            "delivery_retried": self.delivery_retried,
            "delivery_dlq": self.delivery_dlq,
            "offline_stored": self.offline_stored,
            "offline_pulled": self.offline_pulled,
            "latency_p50_ms": round(self.latency_p50, 2),
            "latency_p99_ms": round(self.latency_p99, 2),
        }


class MetricsCollector:
    """Singleton metrics collector that aggregates from all pipeline stages."""

    def __init__(self) -> None:
        self._metrics = PipelineMetrics()
        self._start_time = time.monotonic()

    def record_event_received(self) -> None:
        self._metrics.events_received += 1

    def record_event_published(self) -> None:
        self._metrics.events_published += 1

    def record_notification_generated(self, count: int = 1) -> None:
        self._metrics.notifications_generated += count

    def record_deduplicated(self) -> None:
        self._metrics.notifications_deduplicated += 1

    def record_rate_limited(self) -> None:
        self._metrics.notifications_rate_limited += 1

    def record_aggregated(self, count: int = 1) -> None:
        self._metrics.notifications_aggregated += count

    def record_delivery_attempt(self, latency_ms: float, success: bool) -> None:
        self._metrics.delivery_attempted += 1
        self._metrics.latency_samples.append(latency_ms)
        if success:
            self._metrics.delivery_succeeded += 1
        else:
            self._metrics.delivery_failed += 1
        # Keep latency samples bounded
        if len(self._metrics.latency_samples) > 10000:
            self._metrics.latency_samples = self._metrics.latency_samples[-5000:]

    def record_retry(self) -> None:
        self._metrics.delivery_retried += 1

    def record_dlq(self) -> None:
        self._metrics.delivery_dlq += 1

    def record_offline_stored(self) -> None:
        self._metrics.offline_stored += 1

    def record_offline_pulled(self, count: int = 1) -> None:
        self._metrics.offline_pulled += count

    def get_metrics(self) -> dict:
        uptime = time.monotonic() - self._start_time
        result = self._metrics.to_dict()
        result["uptime_seconds"] = round(uptime, 1)
        if uptime > 0:
            result["events_per_second"] = round(self._metrics.events_received / uptime, 2)
            result["deliveries_per_second"] = round(self._metrics.delivery_attempted / uptime, 2)
        return result
