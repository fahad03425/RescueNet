from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional

from rescuenet.application.schemas import AckPayload, EventEnvelope
from rescuenet.distributed.metrics import NodeMetrics
from rescuenet.networking.base_transport import PeerInfo, TransportAdapter
from rescuenet.networking.ble_protocol import PKT_ACK, PKT_EVENT, fragment_packet
from rescuenet.networking.peer_manager import PeerManager
from rescuenet.node.config import NodeConfig
from rescuenet.node.fault_injector import FaultInjector

logger = logging.getLogger("rescuenet.ble_real")


class BleakBLETransport(TransportAdapter):
    """Real Bluetooth Low Energy (BLE) GATT Client transport using Bleak (Section 21).

    Discovers nearby BLE peripherals advertising the RescueNet custom GATT service UUID
    (e.g., Android BLE peripheral or Linux BlueZ server) and writes fragmented event packets
    to the RescueNet RX characteristic.
    """

    name = "ble"

    def __init__(
        self,
        config: NodeConfig,
        peer_manager: PeerManager,
        fault_injector: FaultInjector,
        metrics: NodeMetrics,
    ) -> None:
        self.config = config
        self.peer_manager = peer_manager
        self.fault_injector = fault_injector
        self.metrics = metrics
        self._running = False
        self._bleak_available = False
        self._scan_task: Optional[asyncio.Task[Any]] = None

    async def start(self) -> None:
        try:
            import bleak  # noqa: F401

            self._bleak_available = True
        except ImportError:
            logger.warning("Bleak library not installed; real BLE adapter disabled.")
            return

        self._running = True
        self._scan_task = asyncio.create_task(
            self._scan_loop(), name=f"{self.config.node_id}:ble_scan"
        )
        logger.info(
            "Node %s Real BLE (Bleak) adapter started [service=%s]",
            self.config.node_id,
            self.config.ble_service_uuid,
        )

    async def stop(self) -> None:
        self._running = False
        if self._scan_task is not None:
            self._scan_task.cancel()
            try:
                await self._scan_task
            except asyncio.CancelledError:
                pass
            self._scan_task = None

    def is_available(self) -> bool:
        return (
            self._bleak_available
            and self._running
            and self.config.ble_mode in ("real", "both")
            and not self.fault_injector.ble_disabled
        )

    def can_reach(self, peer: PeerInfo) -> bool:
        if not self.is_available():
            return False
        if self.fault_injector.is_peer_blocked(peer.node_id):
            return False
        # Real BLE addresses look like MAC/UUIDs (not host:port simulated sockets)
        return bool(peer.ble_address) and "." not in peer.ble_address

    async def _scan_loop(self) -> None:
        from bleak import BleakScanner

        while self._running:
            try:
                if self.is_available():
                    devices = await BleakScanner.discover(
                        timeout=3.0,
                        service_uuids=[self.config.ble_service_uuid],
                    )
                    for dev in devices:
                        node_id = (dev.name or dev.address).replace(" ", "_")
                        await self.peer_manager.upsert_peer(
                            node_id=node_id,
                            name=dev.name or dev.address,
                            ble_address=dev.address,
                            transports=["ble"],
                        )
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("BLE scan error (normal if no Bluetooth radio active): %s", exc)
            await asyncio.sleep(10.0)

    async def _write_gatt_frames(
        self, peer: PeerInfo, pkt_type: int, payload: dict[str, Any]
    ) -> bool:
        if not self.can_reach(peer):
            return False
        from bleak import BleakClient

        try:
            async with BleakClient(peer.ble_address, timeout=5.0) as client:
                mtu = min(max(getattr(client, "mtu_size", 23) - 3, 20), self.config.ble_mtu)
                frames = fragment_packet(pkt_type, payload, mtu=mtu)
                total_bytes = 0
                for frame in frames:
                    await client.write_gatt_char(
                        self.config.ble_rx_char_uuid, frame, response=False
                    )
                    total_bytes += len(frame)
                self.metrics.record_send("ble", total_bytes)
                return True
        except Exception as exc:
            logger.debug("BLE GATT write to %s failed: %s", peer.ble_address, exc)
            return False

    async def send_event(
        self,
        peer: PeerInfo,
        envelope: EventEnvelope,
        sender_node: str,
    ) -> tuple[bool, Optional[dict[str, Any]]]:
        ok = await self._write_gatt_frames(
            peer, PKT_EVENT, {"sender_node": sender_node, "event": envelope.model_dump()}
        )
        return ok, {"transport": "ble_gatt"} if ok else None

    async def send_ack(self, peer: PeerInfo, ack: AckPayload) -> bool:
        return await self._write_gatt_frames(peer, PKT_ACK, ack.model_dump())
