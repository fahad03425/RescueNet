from __future__ import annotations

import json
import logging
from typing import Any, Optional

import httpx

from rescuenet.application.schemas import (
    AckPayload,
    EventEnvelope,
    EventPushPayload,
    HeartbeatPayload,
    HelloPayload,
    SyncBatchResponse,
    SyncRequestPayload,
    SyncSummaryResponse,
)
from rescuenet.distributed.metrics import NodeMetrics
from rescuenet.networking.base_transport import PeerInfo, TransportAdapter
from rescuenet.node.config import NodeConfig
from rescuenet.node.fault_injector import FaultInjector
from rescuenet.node.identity import NodeIdentity

logger = logging.getLogger("rescuenet.wifi")


class WiFiTransport(TransportAdapter):
    """Primary local Wi-Fi LAN HTTP/TCP transport adapter."""

    name = "wifi"

    def __init__(
        self,
        config: NodeConfig,
        fault_injector: FaultInjector,
        metrics: NodeMetrics,
    ) -> None:
        self.config = config
        self.fault_injector = fault_injector
        self.metrics = metrics
        self._client: Optional[httpx.AsyncClient] = None
        self._auth_header = NodeIdentity.compute_internal_token(
            config.internal_secret, config.node_id
        )

    async def start(self) -> None:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(3.5, connect=2.0),
                headers={"X-RescueNet-Token": self._auth_header},
            )

    async def stop(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def is_available(self) -> bool:
        return self.config.enable_wifi and not self.fault_injector.wifi_disabled

    def can_reach(self, peer: PeerInfo) -> bool:
        return (
            self.is_available()
            and bool(peer.wifi_url)
            and not self.fault_injector.is_peer_blocked(peer.node_id)
        )

    async def _post_json(
        self,
        url: str,
        payload: dict[str, Any],
        peer_id: Optional[str] = None,
    ) -> Optional[httpx.Response]:
        if not self.is_available() or self._client is None:
            return None
        if peer_id and self.fault_injector.is_peer_blocked(peer_id):
            return None
        if self.fault_injector.should_drop_packet():
            return None
        await self.fault_injector.maybe_delay()
        raw = json.dumps(payload).encode("utf-8")
        try:
            resp = await self._client.post(
                url,
                content=raw,
                headers={"Content-Type": "application/json"},
            )
            self.metrics.record_send("wifi", len(raw))
            if resp.status_code == 200:
                return resp
            return None
        except httpx.HTTPError:
            return None

    async def _get_json(
        self,
        url: str,
        peer_id: Optional[str] = None,
    ) -> Optional[dict[str, Any]]:
        if not self.is_available() or self._client is None:
            return None
        if peer_id and self.fault_injector.is_peer_blocked(peer_id):
            return None
        await self.fault_injector.maybe_delay()
        try:
            resp = await self._client.get(url)
            self.metrics.record_send("wifi", 64)
            if resp.status_code == 200:
                return resp.json()
            return None
        except httpx.HTTPError:
            return None

    async def send_hello(self, wifi_url: str, hello: HelloPayload) -> Optional[HelloPayload]:
        resp = await self._post_json(f"{wifi_url.rstrip('/')}/internal/hello", hello.model_dump())
        if resp is None:
            return None
        try:
            return HelloPayload(**resp.json())
        except Exception:
            return None

    async def send_heartbeat(self, peer: PeerInfo, hb: HeartbeatPayload) -> bool:
        if not self.can_reach(peer):
            return False
        resp = await self._post_json(
            f"{peer.wifi_url.rstrip('/')}/internal/heartbeat",
            hb.model_dump(),
            peer_id=peer.node_id,
        )
        return resp is not None

    async def send_event(
        self,
        peer: PeerInfo,
        envelope: EventEnvelope,
        sender_node: str,
    ) -> tuple[bool, Optional[dict[str, Any]]]:
        if not self.can_reach(peer):
            return False, None
        body = EventPushPayload(sender_node=sender_node, transport="wifi", event=envelope)
        resp = await self._post_json(
            f"{peer.wifi_url.rstrip('/')}/internal/events",
            body.model_dump(),
            peer_id=peer.node_id,
        )
        if resp is None:
            return False, None
        try:
            return True, resp.json()
        except Exception:
            return True, None

    async def send_ack(self, peer: PeerInfo, ack: AckPayload) -> bool:
        if not self.can_reach(peer):
            return False
        resp = await self._post_json(
            f"{peer.wifi_url.rstrip('/')}/internal/ack",
            ack.model_dump(),
            peer_id=peer.node_id,
        )
        return resp is not None

    async def fetch_sync_summary(self, peer: PeerInfo) -> Optional[SyncSummaryResponse]:
        if not self.can_reach(peer):
            return None
        data = await self._get_json(
            f"{peer.wifi_url.rstrip('/')}/internal/sync/summary",
            peer_id=peer.node_id,
        )
        if data is None:
            return None
        try:
            return SyncSummaryResponse(**data)
        except Exception:
            return None

    async def request_sync_batch(
        self, peer: PeerInfo, req: SyncRequestPayload
    ) -> Optional[SyncBatchResponse]:
        if not self.can_reach(peer):
            return None
        resp = await self._post_json(
            f"{peer.wifi_url.rstrip('/')}/internal/sync/request",
            req.model_dump(),
            peer_id=peer.node_id,
        )
        if resp is None:
            return None
        try:
            return SyncBatchResponse(**resp.json())
        except Exception:
            return None

    async def fetch_peer_list(self, peer: PeerInfo) -> list[dict[str, Any]]:
        if not self.can_reach(peer):
            return []
        data = await self._get_json(
            f"{peer.wifi_url.rstrip('/')}/internal/peers",
            peer_id=peer.node_id,
        )
        if isinstance(data, dict) and isinstance(data.get("peers"), list):
            return data["peers"]
        return []
