from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, Awaitable, Callable, Optional

from rescuenet.application.schemas import SyncRequestPayload
from rescuenet.distributed.metrics import NodeMetrics
from rescuenet.networking.base_transport import PeerInfo
from rescuenet.networking.message_router import MessageRouter
from rescuenet.networking.peer_manager import PeerManager
from rescuenet.networking.wifi_transport import WiFiTransport
from rescuenet.node.config import NodeConfig
from rescuenet.storage.database import DatabaseManager
from rescuenet.storage.event_repository import (
    EventRepository,
    compute_missing_ranges,
    utc_now_iso,
)
from rescuenet.storage.models import PeerSynchronizationRecord

logger = logging.getLogger("rescuenet.anti_entropy")
UINotifyCallback = Callable[[str, dict[str, Any]], Awaitable[None]]


class AntiEntropyEngine:
    """Gap-aware bidirectional anti-entropy event synchronization (Section 14)."""

    def __init__(
        self,
        config: NodeConfig,
        db: DatabaseManager,
        event_repo: EventRepository,
        peer_manager: PeerManager,
        wifi_transport: WiFiTransport,
        message_router: MessageRouter,
        metrics: NodeMetrics,
        on_ui_notify: Optional[UINotifyCallback] = None,
    ) -> None:
        self.config = config
        self.db = db
        self.event_repo = event_repo
        self.peer_manager = peer_manager
        self.wifi_transport = wifi_transport
        self.message_router = message_router
        self.metrics = metrics
        self.on_ui_notify = on_ui_notify
        self._sync_locks: dict[str, asyncio.Lock] = {}

    def _get_peer_lock(self, peer_id: str) -> asyncio.Lock:
        lock = self._sync_locks.get(peer_id)
        if lock is None:
            lock = asyncio.Lock()
            self._sync_locks[peer_id] = lock
        return lock

    async def sync_with_peer(self, peer: PeerInfo) -> int:
        """Bidirectionally reconcile missing events (including mid-sequence gaps) with one peer."""
        if not self.wifi_transport.can_reach(peer):
            return 0

        async with self._get_peer_lock(peer.node_id):
            remote_summary = await self.wifi_transport.fetch_sync_summary(peer)
            if remote_summary is None:
                return 0

            pulled_total = 0

            # 1. Pull missing events from remote peer in bounded batches
            for _ in range(50):
                local_summary = await self.event_repo.get_event_summary()
                missing_local = compute_missing_ranges(
                    local_summary.origin_ranges, remote_summary.origin_ranges
                )
                if not missing_local:
                    break

                req = SyncRequestPayload(
                    requester_node=self.config.node_id,
                    missing_ranges=missing_local,
                    max_events=self.config.sync_batch_size,
                )
                batch = await self.wifi_transport.request_sync_batch(peer, req)
                if batch is None or not batch.events:
                    break

                batch_accepted = 0
                for env in batch.events:
                    res = await self.event_repo.ingest_remote_event(
                        env, source_node=peer.node_id
                    )
                    if res.accepted:
                        batch_accepted += 1
                        pulled_total += 1
                        self.metrics.events_received_unique += 1
                        self.metrics.sync_events_pulled += 1
                        if res.conflict_detected:
                            self.metrics.conflicts_detected += 1
                    elif res.is_duplicate:
                        self.metrics.events_received_duplicate += 1

                if not batch.has_more or batch_accepted == 0:
                    break

            # 2. Push events that remote peer is missing (bidirectional convergence)
            local_summary = await self.event_repo.get_event_summary()
            missing_remote = compute_missing_ranges(
                remote_summary.origin_ranges, local_summary.origin_ranges
            )
            if missing_remote:
                events_to_push, _ = await self.event_repo.get_events_for_sync(
                    event_ids=[],
                    missing_ranges=missing_remote,
                    max_events=self.config.sync_batch_size,
                )
                for env in events_to_push:
                    # Push directly without triggering cascading flood (ttl=0 for direct sync push)
                    sync_env = env.model_copy(update={"ttl": 0})
                    await self.wifi_transport.send_event(
                        peer, sync_env, sender_node=self.config.node_id
                    )

            self.metrics.sync_rounds_completed += 1
            await self._record_sync_metadata(
                peer.node_id,
                status="SYNCED",
                summary=remote_summary.model_dump(),
            )
            if pulled_total > 0 and self.on_ui_notify:
                await self.on_ui_notify(
                    "sync_completed", {"peer_id": peer.node_id, "pulled": pulled_total}
                )
            return pulled_total

    async def sync_all_online_peers(self) -> int:
        peers = await self.peer_manager.get_available_peers(include_recovering=True)
        if not peers:
            return 0
        results = await asyncio.gather(
            *(self.sync_with_peer(p) for p in peers), return_exceptions=True
        )
        return sum(1 for r in results if isinstance(r, int))

    async def _record_sync_metadata(
        self, peer_id: str, status: str, summary: dict[str, Any]
    ) -> None:
        now = utc_now_iso()
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                async with session.begin():
                    rec = await session.get(PeerSynchronizationRecord, peer_id)
                    if rec is None:
                        session.add(
                            PeerSynchronizationRecord(
                                peer_id=peer_id,
                                last_sync=now,
                                sync_status=status,
                                summary=json.dumps(summary),
                            )
                        )
                    else:
                        rec.last_sync = now
                        rec.sync_status = status
                        rec.summary = json.dumps(summary)

    async def run_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.config.anti_entropy_interval_sec)
                await self.sync_all_online_peers()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Anti-entropy loop error: %s", exc)
