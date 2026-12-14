from __future__ import annotations

from typing import TYPE_CHECKING, Any

from fastapi import APIRouter, HTTPException, Request, WebSocket, WebSocketDisconnect

from rescuenet.application.schemas import (
    FaultInjectionUpdate,
    MissingPersonCreateRequest,
    MissingPersonUpdateRequest,
    ResourceCreateRequest,
    ResourceUpdateRequest,
    SOSCreateRequest,
    SOSStatusUpdateRequest,
    VolunteerCreateRequest,
    VolunteerUpdateRequest,
)

if TYPE_CHECKING:
    from rescuenet.node.runtime import NodeRuntime


def build_api_router() -> APIRouter:
    router = APIRouter()

    def rt(request: Request) -> NodeRuntime:
        return request.app.state.runtime

    # ---- Emergency SOS APIs (Section 19.1) ----

    @router.post("/api/sos", status_code=201)
    async def create_sos(req: SOSCreateRequest, request: Request) -> dict[str, Any]:
        return await rt(request).sos_service.create_sos(req)

    @router.get("/api/sos")
    async def list_sos(request: Request) -> list[dict[str, Any]]:
        return await rt(request).sos_service.list_sos()

    @router.get("/api/sos/{sos_id}")
    async def get_sos(sos_id: str, request: Request) -> dict[str, Any]:
        item = await rt(request).sos_service.get_sos(sos_id)
        if item is None:
            raise HTTPException(status_code=404, detail="SOS request not found")
        return item

    @router.post("/api/sos/{sos_id}/status")
    async def update_sos_status(
        sos_id: str, req: SOSStatusUpdateRequest, request: Request
    ) -> dict[str, Any]:
        try:
            item = await rt(request).sos_service.update_sos_status(sos_id, req)
        except PermissionError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        if item is None:
            raise HTTPException(status_code=404, detail="SOS request not found")
        return item

    # ---- Resource APIs (Section 19.2) ----

    @router.post("/api/resources", status_code=201)
    async def create_resource(req: ResourceCreateRequest, request: Request) -> dict[str, Any]:
        return await rt(request).resource_service.create_resource(req)

    @router.get("/api/resources")
    async def list_resources(request: Request) -> list[dict[str, Any]]:
        return await rt(request).resource_service.list_resources()

    @router.put("/api/resources/{resource_id}")
    async def update_resource(
        resource_id: str, req: ResourceUpdateRequest, request: Request
    ) -> dict[str, Any]:
        item = await rt(request).resource_service.update_resource(resource_id, req)
        if item is None:
            raise HTTPException(status_code=404, detail="Resource not found")
        return item

    # ---- Volunteer APIs (Section 19.3) ----

    @router.post("/api/volunteers", status_code=201)
    async def register_volunteer(req: VolunteerCreateRequest, request: Request) -> dict[str, Any]:
        return await rt(request).volunteer_service.register_volunteer(req)

    @router.get("/api/volunteers")
    async def list_volunteers(request: Request) -> list[dict[str, Any]]:
        return await rt(request).volunteer_service.list_volunteers()

    @router.put("/api/volunteers/{volunteer_id}")
    async def update_volunteer(
        volunteer_id: str, req: VolunteerUpdateRequest, request: Request
    ) -> dict[str, Any]:
        item = await rt(request).volunteer_service.update_volunteer(volunteer_id, req)
        if item is None:
            raise HTTPException(status_code=404, detail="Volunteer not found")
        return item

    # ---- Missing-Person APIs (Section 19.4) ----

    @router.post("/api/missing-persons", status_code=201)
    async def create_missing_person(
        req: MissingPersonCreateRequest, request: Request
    ) -> dict[str, Any]:
        return await rt(request).missing_person_service.report_missing_person(req)

    @router.get("/api/missing-persons")
    async def list_missing_persons(request: Request) -> list[dict[str, Any]]:
        return await rt(request).missing_person_service.list_missing_persons()

    @router.put("/api/missing-persons/{report_id}")
    async def update_missing_person(
        report_id: str, req: MissingPersonUpdateRequest, request: Request
    ) -> dict[str, Any]:
        item = await rt(request).missing_person_service.update_missing_person(report_id, req)
        if item is None:
            raise HTTPException(status_code=404, detail="Missing-person report not found")
        return item

    # ---- Local System, Observability & Demo Control APIs ----

    @router.get("/api/system/status")
    async def system_status(request: Request) -> dict[str, Any]:
        return await rt(request).get_status_snapshot()

    @router.get("/api/system/events")
    async def list_events(request: Request, limit: int = 100) -> list[dict[str, Any]]:
        return await rt(request).event_repo.list_events(limit=limit)

    @router.get("/api/system/conflicts")
    async def list_conflicts(request: Request) -> list[dict[str, Any]]:
        return await rt(request).event_repo.list_conflicts()

    @router.post("/api/system/conflicts/{conflict_id}/resolve")
    async def resolve_conflict(conflict_id: str, request: Request) -> dict[str, Any]:
        ok = await rt(request).event_repo.mark_conflict_resolved(conflict_id)
        if not ok:
            raise HTTPException(status_code=404, detail="Conflict not found")
        await rt(request).ws_manager.broadcast("conflict_resolved", {"conflict_id": conflict_id})
        return {"status": "resolved", "conflict_id": conflict_id}

    @router.get("/api/system/acknowledgements")
    async def list_acks(request: Request, event_id: str | None = None) -> list[dict[str, Any]]:
        return await rt(request).event_repo.list_acknowledgements(event_id=event_id)

    @router.get("/api/system/metrics")
    async def get_metrics(request: Request) -> dict[str, Any]:
        return rt(request).metrics.snapshot()

    @router.get("/api/system/peers")
    async def get_peers(request: Request) -> list[dict[str, Any]]:
        runtime = rt(request)
        if runtime.peer_manager is None:
            return []
        return await runtime.peer_manager.list_peers()

    @router.get("/api/system/pending")
    async def get_pending(request: Request) -> list[dict[str, Any]]:
        runtime = rt(request)
        if runtime.message_queue is None:
            return []
        return await runtime.message_queue.list_pending()

    @router.post("/api/system/sync/trigger")
    async def trigger_sync(request: Request) -> dict[str, Any]:
        runtime = rt(request)
        if runtime.anti_entropy is None:
            return {"status": "not_enabled"}
        synced = await runtime.anti_entropy.sync_all_online_peers()
        return {"status": "ok", "synced_peers": synced}

    @router.post("/api/system/faults")
    async def update_faults(req: FaultInjectionUpdate, request: Request) -> dict[str, Any]:
        fi = rt(request).fault_injector
        if req.wifi_disabled is not None:
            fi.wifi_disabled = req.wifi_disabled
        if req.ble_disabled is not None:
            fi.ble_disabled = req.ble_disabled
        if req.clear_blocked_peers:
            fi.blocked_peers.clear()
        if req.block_peer:
            fi.blocked_peers.add(req.block_peer)
        if req.unblock_peer:
            fi.blocked_peers.discard(req.unblock_peer)
        if req.artificial_latency_ms is not None:
            fi.artificial_latency_ms = max(0.0, req.artificial_latency_ms)
        if req.packet_drop_rate is not None:
            fi.packet_drop_rate = max(0.0, min(1.0, req.packet_drop_rate))
        await rt(request).ws_manager.broadcast("faults_updated", fi.to_dict())
        return fi.to_dict()

    @router.websocket("/ws")
    async def dashboard_ws(websocket: WebSocket) -> None:
        runtime: NodeRuntime = websocket.app.state.runtime
        await runtime.ws_manager.connect(websocket)
        try:
            await websocket.send_json(
                {"type": "connected", "data": await runtime.get_status_snapshot()}
            )
            while True:
                # Keep connection alive; ignore client pings/messages
                await websocket.receive_text()
        except WebSocketDisconnect:
            await runtime.ws_manager.disconnect(websocket)
        except Exception:
            await runtime.ws_manager.disconnect(websocket)

    return router
