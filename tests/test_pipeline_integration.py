"""Integration test — runs events through the full pipeline end-to-end."""

import pytest
import asyncio

from src.models.event import Event, EventType
from src.models.notification import NotificationChannel
from src.models.subscription import Subscription
from src.system import NotificationSystem


@pytest.fixture
def system():
    return NotificationSystem()


@pytest.fixture
def system_with_subs(system):
    """System with pre-configured subscriptions."""
    # User A subscribes to order events via push + email
    system.subscription_store.save(Subscription(
        user_id="user-A",
        event_type=EventType.ORDER_PLACED,
        channels=[NotificationChannel.PUSH, NotificationChannel.EMAIL],
    ))
    # User B subscribes to order events via SMS
    system.subscription_store.save(Subscription(
        user_id="user-B",
        event_type=EventType.ORDER_PLACED,
        channels=[NotificationChannel.SMS],
    ))
    # User A subscribes to security alerts via all channels
    system.subscription_store.save(Subscription(
        user_id="user-A",
        event_type=EventType.SECURITY_ALERT,
        channels=[
            NotificationChannel.PUSH,
            NotificationChannel.SMS,
            NotificationChannel.EMAIL,
        ],
    ))
    return system


@pytest.mark.asyncio
async def test_full_pipeline_order_event(system_with_subs):
    """Order event → fan-out to user-A (push+email) and user-B (sms)."""
    event = Event(
        event_type=EventType.ORDER_PLACED,
        source_service="order-service",
        user_id="merchant-1",
        target_user_ids=["user-A", "user-B"],
        payload={"order_id": "ORD-456", "message": "Your order has been placed"},
    )

    await system_with_subs.ingest_event(event)

    metrics = system_with_subs.get_full_metrics()
    assert metrics["pipeline"]["events_received"] == 1
    assert metrics["pipeline"]["notifications_generated"] == 3  # 2 for A + 1 for B


@pytest.mark.asyncio
async def test_deduplication(system_with_subs):
    """Same event ingested twice should deduplicate the second set."""
    event = Event(
        event_type=EventType.ORDER_PLACED,
        source_service="order-service",
        user_id="merchant-1",
        target_user_ids=["user-A"],
        payload={"order_id": "ORD-789"},
    )

    await system_with_subs.ingest_event(event)
    await system_with_subs.ingest_event(event)

    metrics = system_with_subs.get_full_metrics()
    # Second ingestion should have deduplicated notifications
    assert metrics["pipeline"]["events_received"] == 2
    assert metrics["processor"]["deduplicator"]["deduplicated"] > 0


@pytest.mark.asyncio
async def test_security_alert_bypasses_rate_limit(system_with_subs):
    """CRITICAL priority notifications bypass rate limiting."""
    # Send many security alerts — none should be rate-limited
    for i in range(10):
        event = Event(
            event_type=EventType.SECURITY_ALERT,
            source_service="auth-service",
            user_id="system",
            target_user_ids=["user-A"],
            payload={"message": f"Suspicious login attempt #{i}"},
        )
        await system_with_subs.ingest_event(event)

    metrics = system_with_subs.get_full_metrics()
    # All should have been processed (first one is real, rest are deduplication-test
    # but the event_ids are different so they shouldn't dedup)
    assert metrics["processor"]["rate_limiter"]["limited"] == 0


@pytest.mark.asyncio
async def test_offline_store(system_with_subs):
    """Notifications for offline users should be stored for later pull."""
    # Don't send any heartbeat — user-A is offline
    event = Event(
        event_type=EventType.ORDER_PLACED,
        source_service="order-service",
        user_id="merchant-1",
        target_user_ids=["user-A"],
        payload={"order_id": "ORD-999", "message": "Order placed"},
    )

    await system_with_subs.ingest_event(event)

    # User comes online and pulls messages
    messages = system_with_subs.offline_store.pull("user-A")
    assert len(messages) > 0


@pytest.mark.asyncio
async def test_heartbeat_and_status(system_with_subs):
    """Heartbeat marks user as alive, affecting delivery routing."""
    system_with_subs.heartbeat_service.record_heartbeat("user-A")

    from src.client.client_status_tracker import ClientState
    status = system_with_subs.client_tracker.get_status("user-A")
    # Heartbeat alive but no WS → BACKGROUNDED
    assert status == ClientState.BACKGROUNDED


@pytest.mark.asyncio
async def test_metrics_collection(system_with_subs):
    """Verify metrics are collected at each pipeline stage."""
    event = Event(
        event_type=EventType.ORDER_PLACED,
        source_service="order-service",
        user_id="merchant-1",
        target_user_ids=["user-A"],
        payload={"message": "test"},
    )
    await system_with_subs.ingest_event(event)

    metrics = system_with_subs.get_full_metrics()
    assert "pipeline" in metrics
    assert "processor" in metrics
    assert "delivery" in metrics
    assert metrics["pipeline"]["events_received"] >= 1
    assert metrics["pipeline"]["uptime_seconds"] >= 0
