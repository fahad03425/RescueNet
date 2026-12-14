from __future__ import annotations

import asyncio
import logging
import random
from collections import OrderedDict
from typing import Optional

from rescuenet.application.schemas import EventEnvelope
from rescuenet.distributed.metrics import NodeMetrics
from rescuenet.networking.base_transport import PeerInfo
from rescuenet.networking.message_queue import PersistentMessageQueue
from rescuenet.networking.transport_manager import TransportManager
from rescuenet.node.config import NodeConfig

logger = logging.getLogger("rescuenet.gossip")


class GossipEngine:
    """Gossip-based event dissemination with controlled flooding / bounded fanout & store-and-forward."""

    def __init__(
        self,
        config: NodeConfig,
        transport_manager: TransportManager,
        message_queue: PersistentMessageQueue,
        metrics: NodeMetrics,
    ) -> None:
        self.config = config
        self.transport_manager = transport_manager
        self.message_queue = message_queue
        self.metrics = metrics
        # Bounded cache: event_id -> set of peer_ids known to already possess this event
        self._known_by_peer: OrderedDict[str, set[str]] = OrderedDict()
        self._max_cache_size = 5000

    def _mark_peer_knows(self, event_id: str, peer_id: str) -> None:
        if not peer_id:
            return
        peers = self._known_by_peer.get(event_id)
        if peers is None:
            peers = set()
            self._known_by_peer[event_id] = peers
            if len(self._known_by_peer) > self._max_cache_size:
                self._known_by_peer.popitem(last=False)
        else:
            self._known_by_peer.move_to_end(event_id)
        peers.add(peer_id)

    def _peers_knowing(self, event_id: str) -> set[str]:
        return set(self._known_by_peer.get(event_id, ()))

    def _select_peers(self, candidates: list[PeerInfo]) -> list[PeerInfo]:
        if not candidates:
            return []
        if self.config.gossip_mode == "flood" or len(candidates) <= self.config.gossip_fanout:
            return candidates
        return random.sample(candidates, self.config.gossip_fanout)

    async def disseminate_local_event(self, envelope: EventEnvelope) -> int:
        """Disseminate a newly created local event; persist in store-and-forward queue if undelivered."""
        delivered = await self._gossip_send(envelope, exclude_sender="")
        if delivered == 0:
            # No reachable peers right now: keep durably in store-and-forward queue
            await self.message_queue.enqueue(
                envelope,
                destination="BROADCAST",
                exclude_sender="",
                initial_delay_sec=self.config.retry_base_backoff_sec,
            )
        return delivered

    async def forward_event(self, envelope: EventEnvelope, exclude_sender: str) -> int:
        """Forward a received event (TTL already decremented) avoiding bounce-back to sender."""
        self._mark_peer_knows(envelope.event_id, exclude_sender)
        self._mark_peer_knows(envelope.event_id, envelope.origin_node)

        if envelope.ttl <= 0:
            return 0

        delivered = await self._gossip_send(envelope, exclude_sender=exclude_sender)
        if delivered == 0:
            # Check if we have any known peers (even currently unreachable) other than sender/origin
            all_peers = await self.transport_manager.peer_manager.get_all_peers()
            excluded = self._peers_knowing(envelope.event_id) | {
                exclude_sender,
                envelope.origin_node,
                self.config.node_id,
            }
            if any(p.node_id not in excluded for p in all_peers):
                await self.message_queue.enqueue(
                    envelope,
                    destination="BROADCAST",
                    exclude_sender=exclude_sender,
                    initial_delay_sec=self.config.retry_base_backoff_sec,
                )
        return delivered

    async def _gossip_send(self, envelope: EventEnvelope, exclude_sender: str) -> int:
        already_knows = self._peers_knowing(envelope.event_id)
        exclude = already_knows | {self.config.node_id}
        if exclude_sender:
            exclude.add(exclude_sender)
        if envelope.origin_node:
            exclude.add(envelope.origin_node)

        candidates = await self.transport_manager.get_available_peers(exclude=exclude)
        selected = self._select_peers(candidates)
        if not selected:
            return 0

        async def _send_one(peer: PeerInfo) -> bool:
            ok, transport_used, _ = await self.transport_manager.send_event_to_peer(peer, envelope)
            if ok:
                self._mark_peer_knows(envelope.event_id, peer.node_id)
                logger.debug(
                    "Node %s sent %s to %s via %s",
                    self.config.node_id,
                    envelope.event_id,
                    peer.node_id,
                    transport_used,
                )
                return True
            return False

        results = await asyncio.gather(*(_send_one(p) for p in selected), return_exceptions=True)
        return sum(1 for r in results if r is True)

    async def retry_pending_once(self) -> int:
        """Process due store-and-forward queue entries once."""
        due = await self.message_queue.get_due_messages(limit=50)
        delivered_total = 0
        for item in due:
            self.metrics.retries_attempted += 1
            msg_id: str = item["message_id"]
            envelope: EventEnvelope = item["envelope"]
            dest: str = item["destination"]
            exclude_sender: str = item["exclude_sender"]

            if dest != "BROADCAST":
                peer = await self.transport_manager.peer_manager.get_peer(dest)
                if peer is not None:
                    ok, _, _ = await self.transport_manager.send_event_to_peer(peer, envelope)
                    if ok:
                        self._mark_peer_knows(envelope.event_id, peer.node_id)
                        await self.message_queue.mark_status(msg_id, "SENT")
                        delivered_total += 1
                        continue
            else:
                sent_count = await self._gossip_send(envelope, exclude_sender=exclude_sender)
                if sent_count > 0:
                    await self.message_queue.mark_status(msg_id, "SENT")
                    delivered_total += 1
                    continue

            await self.message_queue.schedule_retry(msg_id)

        return delivered_total

    async def run_retry_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.config.retry_interval_sec)
                await self.retry_pending_once()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Retry loop error: %s", exc)
