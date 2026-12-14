from __future__ import annotations

import asyncio
import logging
import random
from typing import Any, Awaitable, Callable, Optional

from rescuenet.application.schemas import AckPayload, EventEnvelope, HeartbeatPayload
from rescuenet.distributed.metrics import NodeMetrics
from rescuenet.networking.base_transport import PeerInfo, TransportAdapter
from rescuenet.networking.ble_protocol import (
    BLEFrameReassembler,
    PKT_ACK,
    PKT_EVENT,
    PKT_HEARTBEAT,
    fragment_packet,
)
from rescuenet.networking.peer_manager import PeerManager
from rescuenet.node.config import NodeConfig
from rescuenet.node.fault_injector import FaultInjector

logger = logging.getLogger("rescuenet.ble_sim")

BLEEventCallback = Callable[[EventEnvelope, str, str, int], Awaitable[Any]]
BLEAckCallback = Callable[[AckPayload], Awaitable[None]]
BLEHeartbeatCallback = Callable[[HeartbeatPayload], Awaitable[None]]


class _SimBLEProtocol(asyncio.DatagramProtocol):
    def __init__(self, on_datagram) -> None:
        self.on_datagram = on_datagram

    def datagram_received(self, data: bytes, addr) -> None:
        self.on_datagram(data, addr)


class SimulatedBLETransport(TransportAdapter):
    """Simulated BLE radio over local UDP sockets enforcing real MTU fragmentation & range graph.

    Allows deterministic multi-hop BLE relaying (Tests 7 & 8) and 10-20 node hybrid benchmarks
    on laptops while exercising the exact same BLE framing, CRC32, and reassembly pipeline.
    """

    name = "ble"

    def __init__(
        self,
        config: NodeConfig,
        peer_manager: PeerManager,
        fault_injector: FaultInjector,
        metrics: NodeMetrics,
        on_event_received: Optional[BLEEventCallback] = None,
        on_ack_received: Optional[BLEAckCallback] = None,
        on_heartbeat_received: Optional[BLEHeartbeatCallback] = None,
    ) -> None:
        self.config = config
        self.peer_manager = peer_manager
        self.fault_injector = fault_injector
        self.metrics = metrics
        self.on_event_received = on_event_received
        self.on_ack_received = on_ack_received
        self.on_heartbeat_received = on_heartbeat_received

        self._transport: Optional[asyncio.DatagramTransport] = None
        self._reassembler = BLEFrameReassembler(timeout_sec=30.0)
        self._neighbor_map: dict[str, tuple[str, int]] = {}

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        port = self.config.resolved_ble_sim_port
        self._transport, _ = await loop.create_datagram_endpoint(
            lambda: _SimBLEProtocol(self._on_raw_frame),
            local_addr=(self.config.ble_sim_host, port),
        )

        # Register configured nearby BLE radio neighbors (format: "NODE_B@127.0.0.1:9102")
        for spec in self.config.ble_sim_neighbors:
            if "@" not in spec:
                continue
            peer_id, addr_str = spec.split("@", 1)
            host, port_str = addr_str.rsplit(":", 1)
            ble_addr = f"{host}:{int(port_str)}"
            self._neighbor_map[peer_id] = (host, int(port_str))
            await self.peer_manager.upsert_peer(
                node_id=peer_id,
                name=f"BLE Peer {peer_id}",
                ble_address=ble_addr,
                transports=["ble"],
            )

        logger.info(
            "Node %s Simulated BLE radio active on %s:%d (MTU=%d, neighbors=%s)",
            self.config.node_id,
            self.config.ble_sim_host,
            port,
            self.config.ble_mtu,
            list(self._neighbor_map.keys()),
        )

    async def stop(self) -> None:
        if self._transport is not None:
            self._transport.close()
            self._transport = None

    def is_available(self) -> bool:
        return (
            self._transport is not None
            and self.config.ble_mode in ("sim", "both")
            and not self.fault_injector.ble_disabled
        )

    def _resolve_ble_target(self, peer: PeerInfo) -> Optional[tuple[str, int]]:
        if peer.node_id in self._neighbor_map:
            return self._neighbor_map[peer.node_id]
        if peer.ble_address and ":" in peer.ble_address:
            host, port_str = peer.ble_address.rsplit(":", 1)
            try:
                return host, int(port_str)
            except ValueError:
                return None
        return None

    def can_reach(self, peer: PeerInfo) -> bool:
        if not self.is_available():
            return False
        if self.fault_injector.is_peer_blocked(peer.node_id):
            return False
        return self._resolve_ble_target(peer) is not None

    async def _send_fragmented(
        self, peer: PeerInfo, pkt_type: int, payload: dict[str, Any]
    ) -> bool:
        if not self.can_reach(peer) or self._transport is None:
            return False
        target = self._resolve_ble_target(peer)
        if target is None:
            return False
        await self.fault_injector.maybe_delay()

        frames = fragment_packet(pkt_type, payload, mtu=self.config.ble_mtu)
        total_bytes = 0
        for frame in frames:
            if self.config.ble_drop_rate > 0 and random.random() < self.config.ble_drop_rate:
                continue
            if self.fault_injector.should_drop_packet():
                continue
            self._transport.sendto(frame, target)
            total_bytes += len(frame)
            # Tiny cooperative yield between BLE fragments
            await asyncio.sleep(0.001)

        self.metrics.record_send("ble", total_bytes)
        return True

    async def send_event(
        self,
        peer: PeerInfo,
        envelope: EventEnvelope,
        sender_node: str,
    ) -> tuple[bool, Optional[dict[str, Any]]]:
        payload = {"sender_node": sender_node, "event": envelope.model_dump()}
        ok = await self._send_fragmented(peer, PKT_EVENT, payload)
        return ok, {"transport": "ble"} if ok else None

    async def send_ack(self, peer: PeerInfo, ack: AckPayload) -> bool:
        return await self._send_fragmented(peer, PKT_ACK, ack.model_dump())

    async def send_heartbeat(self, peer: PeerInfo, hb: HeartbeatPayload) -> bool:
        return await self._send_fragmented(peer, PKT_HEARTBEAT, hb.model_dump())

    def _on_raw_frame(self, data: bytes, addr: tuple[str, int]) -> None:
        if not self.is_available():
            return
        sender_key = f"{addr[0]}:{addr[1]}"
        result = self._reassembler.feed_frame(sender_key, data)
        if result is None:
            return
        pkt_type, decoded, total_wire_bytes = result
        asyncio.create_task(self._dispatch_packet(pkt_type, decoded, total_wire_bytes))

    async def _dispatch_packet(
        self, pkt_type: int, decoded: dict[str, Any], total_wire_bytes: int
    ) -> None:
        try:
            if pkt_type == PKT_EVENT and self.on_event_received is not None:
                sender_node = decoded.get("sender_node", "UNKNOWN_BLE")
                envelope = EventEnvelope(**decoded["event"])
                await self.on_event_received(envelope, sender_node, "ble", total_wire_bytes)
            elif pkt_type == PKT_ACK and self.on_ack_received is not None:
                ack = AckPayload(**decoded)
                await self.on_ack_received(ack)
            elif pkt_type == PKT_HEARTBEAT and self.on_heartbeat_received is not None:
                hb = HeartbeatPayload(**decoded)
                await self.on_heartbeat_received(hb)
        except Exception as exc:
            logger.debug("BLE packet dispatch failed: %s", exc)
