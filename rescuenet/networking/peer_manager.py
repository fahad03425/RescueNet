from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Awaitable, Callable, Optional

from sqlalchemy import select

from rescuenet.networking.base_transport import PeerInfo
from rescuenet.node.identity import TrustRegistry
from rescuenet.storage.database import DatabaseManager
from rescuenet.storage.event_repository import utc_now_iso
from rescuenet.storage.models import NodeRecord

PeerRecoveredCallback = Callable[[PeerInfo], Awaitable[None]]


class PeerManager:
    """Maintains the local peer registry in memory and SQLite (`nodes` table)."""

    def __init__(
        self,
        local_node_id: str,
        db: DatabaseManager,
        trust_registry: TrustRegistry,
        on_peer_recovering: Optional[PeerRecoveredCallback] = None,
    ) -> None:
        self.local_node_id = local_node_id
        self.db = db
        self.trust_registry = trust_registry
        self.on_peer_recovering = on_peer_recovering
        self._peers: dict[str, PeerInfo] = {}
        self._lock = asyncio.Lock()

    async def load_from_db(self) -> None:
        now_mono = time.monotonic()
        async with self.db.session_factory() as session:
            res = await session.execute(select(NodeRecord))
            async with self._lock:
                for rec in res.scalars().all():
                    if rec.node_id == self.local_node_id:
                        continue
                    self._peers[rec.node_id] = PeerInfo(
                        node_id=rec.node_id,
                        name=rec.name,
                        role=rec.role,
                        public_key=rec.public_key,
                        wifi_url=rec.wifi_url,
                        ble_address=rec.ble_address,
                        transports=json.loads(rec.transports),
                        last_seen=rec.last_seen,
                        last_seen_monotonic=now_mono,
                        status=rec.status,
                    )

    async def upsert_peer(
        self,
        node_id: str,
        name: str = "",
        role: str = "NODE",
        public_key: str = "",
        wifi_url: str = "",
        ble_address: str = "",
        transports: Optional[list[str]] = None,
        mark_seen: bool = True,
    ) -> Optional[PeerInfo]:
        if not node_id or node_id == self.local_node_id:
            return None

        if public_key:
            ok = self.trust_registry.register_node(node_id, public_key, role or "NODE")
            if not ok:
                return None

        now_iso = utc_now_iso()
        now_mono = time.monotonic()
        recovered_peer: Optional[PeerInfo] = None

        async with self._lock:
            existing = self._peers.get(node_id)
            if existing is None:
                merged_transports = sorted(set(transports or (["wifi"] if wifi_url else ["ble"])))
                peer = PeerInfo(
                    node_id=node_id,
                    name=name or node_id,
                    role=role or "NODE",
                    public_key=public_key,
                    wifi_url=wifi_url,
                    ble_address=ble_address,
                    transports=merged_transports,
                    last_seen=now_iso,
                    last_seen_monotonic=now_mono,
                    status="ONLINE",
                )
                self._peers[node_id] = peer
            else:
                was_down = existing.status in ("UNAVAILABLE", "SUSPECTED")
                if name:
                    existing.name = name
                if role:
                    existing.role = role
                if public_key:
                    existing.public_key = public_key
                if wifi_url:
                    existing.wifi_url = wifi_url
                if ble_address:
                    existing.ble_address = ble_address
                t_set = set(existing.transports)
                if transports:
                    t_set.update(transports)
                if existing.wifi_url:
                    t_set.add("wifi")
                if existing.ble_address:
                    t_set.add("ble")
                existing.transports = sorted(t_set)
                if mark_seen:
                    existing.last_seen = now_iso
                    existing.last_seen_monotonic = now_mono
                    if was_down:
                        existing.status = "RECOVERING"
                        recovered_peer = existing
                    elif existing.status != "RECOVERING":
                        existing.status = "ONLINE"
                peer = existing

        await self._persist_peer(peer)

        if recovered_peer is not None and self.on_peer_recovering is not None:
            asyncio.create_task(self.on_peer_recovering(recovered_peer))

        return peer

    async def touch_peer(self, node_id: str) -> Optional[PeerInfo]:
        async with self._lock:
            peer = self._peers.get(node_id)
            if peer is None:
                return None
            was_down = peer.status in ("UNAVAILABLE", "SUSPECTED")
            peer.last_seen = utc_now_iso()
            peer.last_seen_monotonic = time.monotonic()
            recovered = False
            if was_down:
                peer.status = "RECOVERING"
                recovered = True
            elif peer.status != "RECOVERING":
                peer.status = "ONLINE"

        await self._persist_peer(peer)
        if recovered and self.on_peer_recovering is not None:
            asyncio.create_task(self.on_peer_recovering(peer))
        return peer

    async def set_status(self, node_id: str, status: str) -> Optional[PeerInfo]:
        async with self._lock:
            peer = self._peers.get(node_id)
            if peer is None or peer.status == status:
                return peer
            peer.status = status
        await self._persist_peer(peer)
        return peer

    async def _persist_peer(self, peer: PeerInfo) -> None:
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                async with session.begin():
                    rec = await session.get(NodeRecord, peer.node_id)
                    if rec is None:
                        session.add(
                            NodeRecord(
                                node_id=peer.node_id,
                                name=peer.name,
                                role=peer.role,
                                public_key=peer.public_key,
                                wifi_url=peer.wifi_url,
                                ble_address=peer.ble_address,
                                transports=json.dumps(peer.transports),
                                last_seen=peer.last_seen,
                                status=peer.status,
                            )
                        )
                    else:
                        rec.name = peer.name
                        rec.role = peer.role
                        rec.public_key = peer.public_key
                        rec.wifi_url = peer.wifi_url
                        rec.ble_address = peer.ble_address
                        rec.transports = json.dumps(peer.transports)
                        rec.last_seen = peer.last_seen
                        rec.status = peer.status

    async def get_peer(self, node_id: str) -> Optional[PeerInfo]:
        async with self._lock:
            return self._peers.get(node_id)

    async def get_all_peers(self) -> list[PeerInfo]:
        async with self._lock:
            return list(self._peers.values())

    async def list_peers(self) -> list[dict[str, Any]]:
        peers = await self.get_all_peers()
        return [p.to_dict() for p in sorted(peers, key=lambda x: x.node_id)]

    async def get_available_peers(
        self,
        exclude: Optional[set[str]] = None,
        include_recovering: bool = True,
    ) -> list[PeerInfo]:
        allowed = {"ONLINE", "RECOVERING"} if include_recovering else {"ONLINE"}
        excluded = exclude or set()
        async with self._lock:
            return [
                p
                for p in self._peers.values()
                if p.status in allowed and p.node_id not in excluded
            ]
