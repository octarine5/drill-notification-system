"""Channel worker — abstract base for all delivery channel adapters."""

from __future__ import annotations

import abc
import logging
from dataclasses import dataclass

from src.models.notification import Notification

logger = logging.getLogger(__name__)


@dataclass
class DeliveryResult:
    success: bool
    provider_response: str = ""
    error_message: str = ""
    latency_ms: float = 0.0


class ChannelWorker(abc.ABC):
    """Base class for delivery channel workers (Push, SMS, Email, WebSocket)."""

    @abc.abstractmethod
    async def deliver(self, notification: Notification) -> DeliveryResult:
        ...

    @abc.abstractmethod
    def channel_name(self) -> str:
        ...

    @property
    @abc.abstractmethod
    def stats(self) -> dict[str, int]:
        ...
