from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from fastapi import APIRouter, Header, HTTPException, Request

from rescuenet.application.schemas import (
    AckPayload,
    EventPushPayload,
    HeartbeatPayload,
    HelloPayload,
    SyncBatchResponse,
    SyncRequestPayload,
    SyncSummaryResponse,
)
from rescuenet.node.identity import NodeIdentity

if TYPE_CHECKING:
    from rescuenet.node.runtime import NodeRuntime


def build_internal_router() -> APIRouter:
    """Internal peer-to-peer distributed communication endpoints (Section 19.5)."""
    router = APIRouter(prefix="/internal", tags=["internal-p2p"])

    def check_wifi_and_auth(request: Request, token: str | None) -> tuple[NodeRuntime, str]:
        rt: NodeRuntime = request.app.state.runtime
        if not rt.config.enable_wifi or rt.fault_injector.wifi_disabled:
            raise HTTPException(status_code=503, detail="Wi-Fi transport disabled")
        sender_id = NodeIdentity.verify_internal_token(rt.config.internal_secret, token)
        if sender_id is None:
            raise HTTPException(status_code=401, detail="Unauthorized internal peer token")
        if rt.fault_injector.is_peer_blocked(sender_id):
            raise HTTPException(status_code=503, detail="Simulated network partition")
        return rt, sender_id

    @router.post("/hello", response_model=HelloPayload)
    async def receive_hello(
        payload: HelloPayload,
        request: Request,
        x_rescuenet_token: str | None = Header(default=None),
    ) -> HelloPayload:
        rt, _ = check_wifi_and_auth(request, x_rescuenet_token)
        if rt.peer_manager is not None:
            await rt.peer_manager.upsert_peer(
                node_id=payload.node_id,
                name=payload.node_name,
                role=payload.role,
                public_key=payload.public_key,
                wifi_url=payload.wifi_url or "",
                ble_address=payload.ble_address or "",
                transports=payload.transports,
            )
            await rt.ws_manager.broadcast("peer_updated", {"node_id": payload.node_id})
        assert rt.peer_discovery is not None
        return await rt.peer_discovery.build_hello()

    @router.post("/heartbeat")
    async def receive_heartbeat(
        payload: HeartbeatPayload,
        request: Request,
        x_rescuenet_token: str | None = Header(default=None),
    ) -> dict[str, Any]:
        rt, _ = check_wifi_and_auth(request, x_rescuenet_token)
        if rt.peer_manager is not None:
            await rt.peer_manager.touch_peer(payload.node_id)
        return {"status": "ok", "node_id": rt.config.node_id}

    @router.post("/events")
    async def receive_event(
        payload: EventPushPayload,
        request: Request,
        x_rescuenet_token: str | None = Header(default=None),
    ) -> dict[str, Any]:
        rt, _ = check_wifi_and_auth(request, x_rescuenet_token)
        assert rt.message_router is not None
        raw_size = len(json.dumps(payload.model_dump()).encode("utf-8"))
        res = await rt.message_router.handle_incoming_event(
            envelope=payload.event,
            sender_node=payload.sender_node,
            transport=payload.transport,
            raw_size_bytes=raw_size,
        )
        return {
            "accepted": res.accepted,
            "duplicate": res.is_duplicate,
            "conflict": res.conflict_detected,
            "reason": res.reason,
            "event_id": payload.event.event_id,
        }

    @router.post("/ack")
    async def receive_ack(
        payload: AckPayload,
        request: Request,
        x_rescuenet_token: str | None = Header(default=None),
    ) -> dict[str, Any]:
        rt, _ = check_wifi_and_auth(request, x_rescuenet_token)
        stored = await rt.event_repo.record_acknowledgement(payload)
        if stored:
            rt.metrics.acks_received += 1
        if rt.message_queue is not None:
            await rt.message_queue.mark_acknowledged(
                event_id=payload.event_id,
                peer_id=payload.acknowledging_node,
                ack_type=payload.acknowledgement_type,
            )
        return {"status": "ok", "stored": stored}

    @router.get("/sync/summary", response_model=SyncSummaryResponse)
    async def get_sync_summary(
        request: Request,
        x_rescuenet_token: str | None = Header(default=None),
    ) -> SyncSummaryResponse:
        rt, sender_id = check_wifi_and_auth(request, x_rescuenet_token)
        if rt.peer_manager is not None:
            await rt.peer_manager.touch_peer(sender_id)
        return await rt.event_repo.get_event_summary()

    @router.post("/sync/request", response_model=SyncBatchResponse)
    async def handle_sync_request(
        payload: SyncRequestPayload,
        request: Request,
        x_rescuenet_token: str | None = Header(default=None),
    ) -> SyncBatchResponse:
        rt, _ = check_wifi_and_auth(request, x_rescuenet_token)
        if rt.peer_manager is not None:
            await rt.peer_manager.touch_peer(payload.requester_node)
        events, has_more = await rt.event_repo.get_events_for_sync(
            event_ids=payload.event_ids,
            missing_ranges=payload.missing_ranges,
            max_events=min(payload.max_events, rt.config.sync_batch_size),
        )
        return SyncBatchResponse(
            sender_node=rt.config.node_id,
            events=events,
            has_more=has_more,
        )

    @router.get("/peers")
    async def get_peers(
        request: Request,
        x_rescuenet_token: str | None = Header(default=None),
    ) -> dict[str, Any]:
        rt, _ = check_wifi_and_auth(request, x_rescuenet_token)
        peers = await rt.peer_manager.list_peers() if rt.peer_manager else []
        return {"node_id": rt.config.node_id, "peers": peers}

    return router
