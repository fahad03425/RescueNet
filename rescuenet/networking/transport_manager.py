from __future__ import annotations

import logging
from typing import Any, Optional

from rescuenet.application.schemas import AckPayload, EventEnvelope
from rescuenet.distributed.metrics import NodeMetrics
from rescuenet.networking.base_transport import PeerInfo, TransportAdapter
from rescuenet.networking.peer_manager import PeerManager

logger = logging.getLogger("rescuenet.transport_manager")


class TransportManager:
    """Unified hybrid transport abstraction over Wi-Fi LAN and BLE adapters (Section 9.2)."""

    def __init__(
        self,
        local_node_id: str,
        peer_manager: PeerManager,
        metrics: NodeMetrics,
        wifi_transport: Optional[TransportAdapter] = None,
        ble_adapters: Optional[list[TransportAdapter]] = None,
    ) -> None:
        self.local_node_id = local_node_id
        self.peer_manager = peer_manager
        self.metrics = metrics
        self.wifi_transport = wifi_transport
        self.ble_adapters: list[TransportAdapter] = ble_adapters or []

    def add_ble_adapter(self, adapter: TransportAdapter) -> None:
        self.ble_adapters.append(adapter)

    async def get_available_peers(self, exclude: Optional[set[str]] = None) -> list[PeerInfo]:
        """Return peers reachable through at least one currently available transport."""
        candidates = await self.peer_manager.get_available_peers(exclude=exclude)
        reachable: list[PeerInfo] = []
        for peer in candidates:
            if self._can_reach_any(peer):
                reachable.append(peer)
        return reachable

    def _can_reach_any(self, peer: PeerInfo) -> bool:
        if self.wifi_transport is not None and self.wifi_transport.can_reach(peer):
            return True
        for ble in self.ble_adapters:
            if ble.can_reach(peer):
                return True
        return False

    async def send_event_to_peer(
        self,
        peer: PeerInfo,
        envelope: EventEnvelope,
    ) -> tuple[bool, Optional[str], Optional[dict[str, Any]]]:
        """Transport selection logic (Section 9.2):
        1. Prefer Wi-Fi LAN if available and peer is reachable.
        2. Fallback to BLE adapter if Wi-Fi is unavailable or fails.
        """
        # 1. Primary transport: Wi-Fi LAN
        if self.wifi_transport is not None and self.wifi_transport.can_reach(peer):
            ok, resp = await self.wifi_transport.send_event(
                peer, envelope, sender_node=self.local_node_id
            )
            if ok:
                return True, "wifi", resp

        # 2. Fallback transport: BLE (real or simulated)
        for ble in self.ble_adapters:
            if ble.can_reach(peer):
                ok, resp = await ble.send_event(peer, envelope, sender_node=self.local_node_id)
                if ok:
                    return True, "ble", resp

        return False, None, None

    async def send_ack_to_peer(self, peer_id: str, ack: AckPayload) -> bool:
        peer = await self.peer_manager.get_peer(peer_id)
        if peer is None:
            return False
        if self.wifi_transport is not None and self.wifi_transport.can_reach(peer):
            if await self.wifi_transport.send_ack(peer, ack):
                self.metrics.acks_sent += 1
                return True
        for ble in self.ble_adapters:
            if ble.can_reach(peer):
                if await ble.send_ack(peer, ack):
                    self.metrics.acks_sent += 1
                    return True
        return False
