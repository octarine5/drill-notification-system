"""Unit tests for the notification processing pipeline."""

import pytest
from src.models.notification import (
    Notification,
    NotificationChannel,
    NotificationPriority,
)
from src.processing.rate_limiter import RateLimiter
from src.processing.deduplicator import Deduplicator
from src.processing.aggregator import NotificationAggregator
from src.processing.priority_queue import PriorityQueueManager


def _make_notif(user="u1", channel=NotificationChannel.PUSH, priority=NotificationPriority.NORMAL, event_id="e1"):
    return Notification(
        event_id=event_id,
        user_id=user,
        channel=channel,
        priority=priority,
        title="Test",
        body="Test body",
    )


class TestRateLimiter:
    def test_allows_under_limit(self):
        rl = RateLimiter()
        notif = _make_notif()
        assert rl.check(notif) is True

    def test_critical_bypasses_limit(self):
        rl = RateLimiter()
        # Exhaust the bucket first
        for i in range(100):
            rl.check(_make_notif(event_id=f"e{i}"))
        # Critical should still pass
        critical = _make_notif(priority=NotificationPriority.CRITICAL, event_id="critical")
        assert rl.check(critical) is True

    def test_stats_tracking(self):
        rl = RateLimiter()
        rl.check(_make_notif())
        stats = rl.stats
        assert stats["passed"] >= 1


class TestDeduplicator:
    def test_first_is_not_duplicate(self):
        dd = Deduplicator()
        notif = _make_notif()
        assert dd.is_duplicate(notif) is False

    def test_second_is_duplicate(self):
        dd = Deduplicator()
        notif = _make_notif()
        dd.is_duplicate(notif)
        assert dd.is_duplicate(notif) is True

    def test_different_channel_not_duplicate(self):
        dd = Deduplicator()
        n1 = _make_notif(channel=NotificationChannel.PUSH)
        n2 = _make_notif(channel=NotificationChannel.EMAIL)
        dd.is_duplicate(n1)
        assert dd.is_duplicate(n2) is False


class TestAggregator:
    def test_low_priority_aggregated(self):
        agg = NotificationAggregator(threshold=3)
        notif = _make_notif(priority=NotificationPriority.LOW)
        assert agg.should_aggregate(notif) is True

    def test_high_priority_not_aggregated(self):
        agg = NotificationAggregator()
        notif = _make_notif(priority=NotificationPriority.HIGH)
        assert agg.should_aggregate(notif) is False

    def test_digest_created_at_threshold(self):
        agg = NotificationAggregator(threshold=3)
        for i in range(2):
            result = agg.add(_make_notif(priority=NotificationPriority.LOW, event_id=f"e{i}"))
            assert result is None
        # Third should trigger digest
        result = agg.add(_make_notif(priority=NotificationPriority.LOW, event_id="e2"))
        assert result is not None
        assert "3" in result.body or "+2" in result.title


class TestPriorityQueue:
    def test_critical_dequeued_first(self):
        pq = PriorityQueueManager()
        low = _make_notif(priority=NotificationPriority.LOW, event_id="low")
        critical = _make_notif(priority=NotificationPriority.CRITICAL, event_id="critical")

        pq.enqueue(low)
        pq.enqueue(critical)

        result = pq.dequeue()
        assert result.priority == NotificationPriority.CRITICAL

    def test_batch_dequeue(self):
        pq = PriorityQueueManager()
        for i in range(5):
            pq.enqueue(_make_notif(event_id=f"e{i}"))
        batch = pq.dequeue_batch(3)
        assert len(batch) == 3
        assert pq.size == 2
