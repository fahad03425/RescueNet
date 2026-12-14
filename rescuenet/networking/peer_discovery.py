from __future__ import annotations

import asyncio
import json
import logging
import socket
from typing import Optional

from rescuenet.application.schemas import HelloPayload
from rescuenet.networking.peer_manager import PeerManager
from rescuenet.networking.wifi_transport import WiFiTransport
from rescuenet.node.config import NodeConfig
from rescuenet.node.identity import NodeIdentity
from rescuenet.storage.event_repository import EventRepository, utc_now_iso

logger = logging.getLogger("rescuenet.discovery")


class _UDPDiscoveryProtocol(asyncio.DatagramProtocol):
    def __init__(self, on_beacon):
        self.on_beacon = on_beacon

    def datagram_received(self, data: bytes, addr) -> None:
        try:
            msg = json.loads(data.decode("utf-8"))
            if isinstance(msg, dict) and msg.get("type") == "RESCUENET_HELLO":
                asyncio.create_task(self.on_beacon(msg))
        except Exception:
            pass


class PeerDiscovery:
    """Discovers peers via Wi-Fi UDP broadcast beacons and configured seed peer URLs."""

    def __init__(
        self,
        config: NodeConfig,
        identity: NodeIdentity,
        event_repo: EventRepository,
        peer_manager: PeerManager,
        wifi_transport: WiFiTransport,
    ) -> None:
        self.config = config
        self.identity = identity
        self.event_repo = event_repo
        self.peer_manager = peer_manager
        self.wifi_transport = wifi_transport
        self._udp_transport: Optional[asyncio.DatagramTransport] = None
        self._running = False

    async def build_hello(self) -> HelloPayload:
        _, l_clock, _ = await self.event_repo.get_clocks()
        transports = []
        if self.config.enable_wifi:
            transports.append("wifi")
        if self.config.ble_mode != "off":
            transports.append("ble")
        ble_addr = (
            f"{self.config.ble_sim_host}:{self.config.resolved_ble_sim_port}"
            if self.config.ble_mode in ("sim", "both")
            else None
        )
        return HelloPayload(
            node_id=self.config.node_id,
            node_name=self.config.node_name,
            role=self.config.role,
            public_key=self.identity.public_key_b64,
            wifi_url=self.config.base_url if self.config.enable_wifi else None,
            ble_address=ble_addr,
            transports=transports,
            logical_clock=l_clock,
            timestamp=utc_now_iso(),
        )

    async def start(self) -> None:
        self._running = True
        if self.config.enable_udp_discovery and self.config.enable_wifi:
            await self._start_udp_listener()

    async def stop(self) -> None:
        self._running = False
        if self._udp_transport is not None:
            self._udp_transport.close()
            self._udp_transport = None

    async def _start_udp_listener(self) -> None:
        loop = asyncio.get_running_loop()
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        try:
            sock.bind(("", self.config.udp_discovery_port))
            self._udp_transport, _ = await loop.create_datagram_endpoint(
                lambda: _UDPDiscoveryProtocol(self._handle_udp_beacon),
                sock=sock,
            )
            logger.info(
                "Node %s UDP discovery listening on port %d",
                self.config.node_id,
                self.config.udp_discovery_port,
            )
        except OSError as exc:
            sock.close()
            logger.warning("UDP discovery bind skipped (%s)", exc)

    async def _handle_udp_beacon(self, msg: dict) -> None:
        peer_id = msg.get("node_id")
        wifi_url = msg.get("wifi_url")
        if not peer_id or peer_id == self.config.node_id or not wifi_url:
            return
        await self.handshake_with_url(wifi_url)

    async def broadcast_udp_beacon(self) -> None:
        if not self.config.enable_udp_discovery or not self.wifi_transport.is_available():
            return
        hello = await self.build_hello()
        payload = json.dumps(
            {
                "type": "RESCUENET_HELLO",
                "node_id": hello.node_id,
                "wifi_url": hello.wifi_url,
            }
        ).encode("utf-8")
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            sock.sendto(payload, (self.config.udp_broadcast_addr, self.config.udp_discovery_port))
            sock.close()
        except OSError:
            pass

    async def handshake_with_url(self, wifi_url: str) -> bool:
        if not self.wifi_transport.is_available():
            return False
        if wifi_url.rstrip("/") == self.config.base_url.rstrip("/"):
            return False
        hello = await self.build_hello()
        remote = await self.wifi_transport.send_hello(wifi_url, hello)
        if remote is None or remote.node_id == self.config.node_id:
            return False
        await self.peer_manager.upsert_peer(
            node_id=remote.node_id,
            name=remote.node_name,
            role=remote.role,
            public_key=remote.public_key,
            wifi_url=remote.wifi_url or wifi_url,
            ble_address=remote.ble_address or "",
            transports=remote.transports,
        )
        return True

    async def bootstrap_seeds(self) -> int:
        connected = 0
        for url in self.config.seed_peers:
            if await self.handshake_with_url(url):
                connected += 1
        return connected

    async def run_discovery_loop(self) -> None:
        """Periodically connects to seed peers and broadcasts UDP beacons."""
        await asyncio.sleep(0.15)
        while self._running:
            try:
                await self.bootstrap_seeds()
                if self.config.enable_udp_discovery:
                    await self.broadcast_udp_beacon()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Discovery tick error: %s", exc)
            await asyncio.sleep(self.config.udp_discovery_interval_sec)
