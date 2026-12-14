from __future__ import annotations

from typing import Any, Optional

from rescuenet.application.event_service import EventService
from rescuenet.application.schemas import SOSCreateRequest, SOSStatusUpdateRequest


class SOSService:
    def __init__(self, event_service: EventService) -> None:
        self.event_service = event_service
        self.repo = event_service.repository

    async def create_sos(self, req: SOSCreateRequest) -> dict[str, Any]:
        ev = await self.event_service.publish_local_event(
            event_type="SOS_CREATED",
            entity_id=None,
            payload=req.model_dump(),
            priority=req.priority,
        )
        record = await self.repo.get_sos(ev.entity_id)
        return record or {"sos_id": ev.entity_id, "event_id": ev.event_id}

    async def update_sos_status(self, sos_id: str, req: SOSStatusUpdateRequest) -> Optional[dict[str, Any]]:
        existing = await self.repo.get_sos(sos_id)
        if existing is None:
            return None
        ev = await self.event_service.publish_local_event(
            event_type="SOS_STATUS_UPDATED",
            entity_id=sos_id,
            payload=req.model_dump(exclude_none=True),
            priority=req.priority or existing["priority"],
        )
        return await self.repo.get_sos(ev.entity_id)

    async def list_sos(self) -> list[dict[str, Any]]:
        return await self.repo.list_sos()

    async def get_sos(self, sos_id: str) -> Optional[dict[str, Any]]:
        return await self.repo.get_sos(sos_id)
