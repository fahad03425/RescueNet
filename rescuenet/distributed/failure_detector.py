from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Awaitable, Callable, Optional

from rescuenet.application.schemas import HeartbeatPayload
from rescuenet.networking.peer_manager import PeerManager
from rescuenet.networking.wifi_transport import WiFiTransport
from rescuenet.node.config import NodeConfig
from rescuenet.storage.event_repository import EventRepository, utc_now_iso

logger = logging.getLogger("rescuenet.failure_detector")
UINotifyCallback = Callable[[str, dict[str, Any]], Awaitable[None]]


class FailureDetector:
    """Heartbeat-based peer failure suspicion and recovery trigger (Section 15)."""

    def __init__(
        self,
        config: NodeConfig,
        event_repo: EventRepository,
        peer_manager: PeerManager,
        wifi_transport: WiFiTransport,
        ble_transport: Any = None,
        on_ui_notify: Optional[UINotifyCallback] = None,
    ) -> None:
        self.config = config
        self.event_repo = event_repo
        self.peer_manager = peer_manager
        self.wifi_transport = wifi_transport
        self.ble_transport = ble_transport
        self.on_ui_notify = on_ui_notify
        self._heartbeat_seq = 0

    async def tick_once(self) -> None:
        peers = await self.peer_manager.get_all_peers()
        if not peers:
            return

        self._heartbeat_seq += 1
        _, l_clock, _ = await self.event_repo.get_clocks()
        ev_count = await self.event_repo.get_event_count()

        transports = []
        if self.config.enable_wifi:
            transports.append("wifi")
        if self.config.ble_mode != "off":
            transports.append("ble")

        hb = HeartbeatPayload(
            node_id=self.config.node_id,
            sequence_number=self._heartbeat_seq,
            logical_clock=l_clock,
            timestamp=utc_now_iso(),
            transports=transports,
            event_count=ev_count,
        )

        async def _probe(peer):
            if peer.wifi_url and self.wifi_transport.can_reach(peer):
                ok = await self.wifi_transport.send_heartbeat(peer, hb)
                if ok:
                    await self.peer_manager.touch_peer(peer.node_id)
                    return
            elif self.ble_transport is not None and self.ble_transport.can_reach(peer):
                # Send lightweight BLE heartbeat beacon; receiver updates last_seen via incoming frames
                await self.ble_transport.send_heartbeat(peer, hb)
            # Evaluate timeout without assuming crash on first missed heartbeat
            elapsed = time.monotonic() - peer.last_seen_monotonic
            if elapsed >= self.config.unavailable_timeout_sec:
                if peer.status != "UNAVAILABLE":
                    await self.peer_manager.set_status(peer.node_id, "UNAVAILABLE")
                    logger.info("Node %s marked peer %s UNAVAILABLE", self.config.node_id, peer.node_id)
                    if self.on_ui_notify:
                        await self.on_ui_notify(
                            "peer_status", {"node_id": peer.node_id, "status": "UNAVAILABLE"}
                        )
            elif elapsed >= self.config.suspect_timeout_sec:
                if peer.status == "ONLINE":
                    await self.peer_manager.set_status(peer.node_id, "SUSPECTED")
                    logger.info("Node %s marked peer %s SUSPECTED", self.config.node_id, peer.node_id)
                    if self.on_ui_notify:
                        await self.on_ui_notify(
                            "peer_status", {"node_id": peer.node_id, "status": "SUSPECTED"}
                        )

        await asyncio.gather(*(_probe(p) for p in peers), return_exceptions=True)

    async def run_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.config.heartbeat_interval_sec)
                await self.tick_once()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Failure detector error: %s", exc)
