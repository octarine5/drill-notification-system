"""NotificationSystem — wires all components together into a complete pipeline.

This is the top-level orchestrator. It creates all components, connects them,
and provides the main entry points for event ingestion and system metrics.
"""

from __future__ import annotations

import logging

from src.models.event import Event
from src.models.notification import Notification
from src.storage.repository import (
    EventStore,
    NotificationStore,
    SubscriptionStore,
    DeliveryStore,
    DeviceStore,
)
from src.pipeline.event_publisher import EventPublisher
from src.pipeline.event_ingestion import EventIngestionService
from src.pipeline.subscription_router import SubscriptionRouter
from src.processing.notification_processor import NotificationProcessor
from src.processing.rate_limiter import RateLimiter
from src.processing.deduplicator import Deduplicator
from src.processing.aggregator import NotificationAggregator
from src.processing.priority_queue import PriorityQueueManager
from src.delivery.delivery_manager import DeliveryManager
from src.delivery.push_adapter import PushAdapter
from src.delivery.sms_adapter import SMSAdapter
from src.delivery.email_adapter import EmailAdapter
from src.delivery.websocket_adapter import WebSocketAdapter
from src.client.heartbeat_service import HeartbeatService
from src.client.client_status_tracker import ClientStatusTracker
from src.client.offline_store import OfflineMessageStore
from src.observability.metrics import MetricsCollector

logger = logging.getLogger(__name__)


class NotificationSystem:
    """Complete notification system with all components wired together."""

    def __init__(self) -> None:
        # Storage
        self.event_store = EventStore()
        self.notification_store = NotificationStore()
        self.subscription_store = SubscriptionStore()
        self.delivery_store = DeliveryStore()
        self.device_store = DeviceStore()

        # Observability
        self.metrics = MetricsCollector()

        # Delivery channels
        self.push_adapter = PushAdapter()
        self.sms_adapter = SMSAdapter()
        self.email_adapter = EmailAdapter()
        self.ws_adapter = WebSocketAdapter()

        # Delivery manager
        self.delivery_manager = DeliveryManager(
            notification_store=self.notification_store,
            delivery_store=self.delivery_store,
        )
        self.delivery_manager.register_worker("push", self.push_adapter)
        self.delivery_manager.register_worker("sms", self.sms_adapter)
        self.delivery_manager.register_worker("email", self.email_adapter)
        self.delivery_manager.register_worker("websocket", self.ws_adapter)
        self.delivery_manager.register_worker("in_app", self.ws_adapter)

        # Processing pipeline
        self.rate_limiter = RateLimiter()
        self.deduplicator = Deduplicator()
        self.aggregator = NotificationAggregator()
        self.priority_queue = PriorityQueueManager()

        self.processor = NotificationProcessor(
            notification_store=self.notification_store,
            rate_limiter=self.rate_limiter,
            deduplicator=self.deduplicator,
            aggregator=self.aggregator,
            priority_queue=self.priority_queue,
        )

        # Wire processor to delivery manager
        self.processor.register_delivery_handler(self._on_deliver)

        # Client-side
        self.heartbeat_service = HeartbeatService()
        self.client_tracker = ClientStatusTracker(
            heartbeat_service=self.heartbeat_service,
            ws_adapter=self.ws_adapter,
        )
        self.offline_store = OfflineMessageStore()

        # Subscription router
        self.router = SubscriptionRouter(
            subscription_store=self.subscription_store,
            notification_store=self.notification_store,
        )
        self.router.register_handler(self._on_notification_created)

        # Event publisher
        self.publisher = EventPublisher(num_partitions=16)
        self.publisher.register_handler(self._on_event_published)

        # Event ingestion
        self.ingestion = EventIngestionService(
            event_store=self.event_store,
            publisher=self.publisher,
        )

        logger.info("NotificationSystem initialized — all components wired")

    async def ingest_event(self, event: Event) -> Event:
        """Main entry point: ingest an event and process it through the full pipeline."""
        self.metrics.record_event_received()
        result = await self.ingestion.ingest(event)
        return result

    async def _on_event_published(self, event: Event) -> None:
        """Called when an event is published — route to subscriptions."""
        self.metrics.record_event_published()
        notifications = await self.router.route(event)
        self.metrics.record_notification_generated(len(notifications))

    async def _on_notification_created(self, notification: Notification) -> None:
        """Called when a notification is created — process through pipeline."""
        await self.processor.process(notification)

    async def _on_deliver(self, notification: Notification) -> None:
        """Called when a notification is ready for delivery — check online/offline status."""
        # Check if user is offline — store for later pull
        if self.client_tracker.should_store_offline(notification.user_id):
            self.offline_store.store(notification)
            self.metrics.record_offline_stored()

        # Deliver via the appropriate channel
        record = await self.delivery_manager.deliver(notification)
        self.metrics.record_delivery_attempt(
            latency_ms=record.latency_ms or 0,
            success=record.status.value == "success",
        )

    def get_full_metrics(self) -> dict:
        return {
            "pipeline": self.metrics.get_metrics(),
            "processor": self.processor.stats,
            "delivery": self.delivery_manager.stats,
            "offline_store": self.offline_store.stats,
            "event_store": {"count": self.event_store.count()},
            "notification_store": {
                "count": self.notification_store.count(),
                "by_status": self.notification_store.count_by_status(),
            },
            "heartbeat": {"active_clients": self.heartbeat_service.active_count},
        }
