"""Client status tracker — determines online/offline state for delivery routing.

Combines heartbeat data with WebSocket connection state to determine
whether to deliver via real-time channel or store for offline pull.
"""

from __future__ import annotations

import logging
from enum import Enum

from src.client.heartbeat_service import HeartbeatService
from src.delivery.websocket_adapter import WebSocketAdapter

logger = logging.getLogger(__name__)


class ClientState(str, Enum):
    ONLINE = "online"          # heartbeat active + WS connected
    BACKGROUNDED = "backgrounded"  # heartbeat active, WS disconnected (push OK)
    OFFLINE = "offline"        # no heartbeat


class ClientStatusTracker:
    def __init__(
        self,
        heartbeat_service: HeartbeatService,
        ws_adapter: WebSocketAdapter,
    ) -> None:
        self._heartbeat = heartbeat_service
        self._ws = ws_adapter

    def get_status(self, user_id: str) -> ClientState:
        heartbeat_alive = self._heartbeat.is_alive(user_id)
        ws_connected = self._ws.is_online(user_id)

        if heartbeat_alive and ws_connected:
            return ClientState.ONLINE
        elif heartbeat_alive:
            return ClientState.BACKGROUNDED
        else:
            return ClientState.OFFLINE

    def should_use_push(self, user_id: str) -> bool:
        """Push is appropriate for BACKGROUNDED and OFFLINE users."""
        status = self.get_status(user_id)
        return status in (ClientState.BACKGROUNDED, ClientState.OFFLINE)

    def should_use_websocket(self, user_id: str) -> bool:
        """WebSocket is appropriate for ONLINE users."""
        return self.get_status(user_id) == ClientState.ONLINE

    def should_store_offline(self, user_id: str) -> bool:
        """Store for later pull if user is fully OFFLINE."""
        return self.get_status(user_id) == ClientState.OFFLINE
