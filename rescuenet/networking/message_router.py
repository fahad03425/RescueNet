from __future__ import annotations

import asyncio
import logging
import uuid
from typing import Any, Awaitable, Callable, Optional

from rescuenet.application.schemas import AckPayload, EventEnvelope
from rescuenet.distributed.metrics import NodeMetrics
from rescuenet.networking.peer_manager import PeerManager
from rescuenet.node.fault_injector import FaultInjector
from rescuenet.storage.event_repository import EventRepository, IngestResult, utc_now_iso

logger = logging.getLogger("rescuenet.router")

ForwardCallback = Callable[[EventEnvelope, str], Awaitable[None]]
SendAckCallback = Callable[[str, AckPayload], Awaitable[None]]
UINotifyCallback = Callable[[str, dict[str, Any]], Awaitable[None]]


class MessageRouter:
    """Unified ingress pipeline for events received over Wi-Fi or BLE (Section 10.3)."""

    def __init__(
        self,
        local_node_id: str,
        event_repo: EventRepository,
        peer_manager: PeerManager,
        fault_injector: FaultInjector,
        metrics: NodeMetrics,
        on_forward: Optional[ForwardCallback] = None,
        on_send_ack: Optional[SendAckCallback] = None,
        on_ui_notify: Optional[UINotifyCallback] = None,
    ) -> None:
        self.local_node_id = local_node_id
        self.event_repo = event_repo
        self.peer_manager = peer_manager
        self.fault_injector = fault_injector
        self.metrics = metrics
        self.on_forward = on_forward
        self.on_send_ack = on_send_ack
        self.on_ui_notify = on_ui_notify

    async def handle_incoming_event(
        self,
        envelope: EventEnvelope,
        sender_node: str,
        transport: str = "wifi",
        raw_size_bytes: int = 0,
    ) -> IngestResult:
        self.metrics.record_receive(transport, raw_size_bytes or 256)

        if self.fault_injector.is_peer_blocked(sender_node):
            return IngestResult(accepted=False, reason="peer_blocked_fault")

        await self.peer_manager.touch_peer(sender_node)

        result = await self.event_repo.ingest_remote_event(envelope, source_node=sender_node)
        if result.is_duplicate:
            self.metrics.events_received_duplicate += 1
            return result

        if not result.accepted:
            self.metrics.events_rejected_invalid += 1
            logger.warning(
                "Node %s rejected event %s from %s (%s)",
                self.local_node_id,
                envelope.event_id,
                sender_node,
                result.reason,
            )
            return result

        # Accepted unique event
        self.metrics.events_received_unique += 1
        self.metrics.record_remote_delivery_latency(envelope.timestamp)
        if result.conflict_detected:
            self.metrics.conflicts_detected += 1

        # Determine ACK type: RELAYED if we will forward, else RECEIVED
        will_forward = envelope.ttl > 0 and self.on_forward is not None
        ack = AckPayload(
            ack_id=f"ack_{self.local_node_id}_{envelope.event_id}_{uuid.uuid4().hex[:6]}",
            event_id=envelope.event_id,
            acknowledging_node=self.local_node_id,
            acknowledgement_type="RELAYED" if will_forward else "RECEIVED",
            timestamp=utc_now_iso(),
        )
        if self.on_send_ack is not None and sender_node != self.local_node_id:
            asyncio.create_task(self.on_send_ack(sender_node, ack))

        if self.on_ui_notify is not None:
            event_name = "conflict_detected" if result.conflict_detected else "event_received"
            await self.on_ui_notify(event_name, envelope.model_dump())

        # Decrement TTL and forward to other peers (avoiding sender bounce-back)
        if will_forward and self.on_forward is not None:
            forwarded = envelope.model_copy(update={"ttl": envelope.ttl - 1})
            asyncio.create_task(self.on_forward(forwarded, sender_node))

        return result
