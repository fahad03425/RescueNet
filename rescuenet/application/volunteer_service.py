from __future__ import annotations

from typing import Any, Optional

from rescuenet.application.event_service import EventService
from rescuenet.application.schemas import VolunteerCreateRequest, VolunteerUpdateRequest


class VolunteerService:
    def __init__(self, event_service: EventService) -> None:
        self.event_service = event_service
        self.repo = event_service.repository

    async def register_volunteer(self, req: VolunteerCreateRequest) -> dict[str, Any]:
        ev = await self.event_service.publish_local_event(
            event_type="VOLUNTEER_REGISTERED",
            entity_id=None,
            payload=req.model_dump(),
            priority="LOW",
        )
        record = await self.repo.get_volunteer(ev.entity_id)
        return record or {"volunteer_id": ev.entity_id, "event_id": ev.event_id}

    async def update_volunteer(
        self, volunteer_id: str, req: VolunteerUpdateRequest
    ) -> Optional[dict[str, Any]]:
        existing = await self.repo.get_volunteer(volunteer_id)
        if existing is None:
            return None
        ev = await self.event_service.publish_local_event(
            event_type="VOLUNTEER_STATUS_CHANGED",
            entity_id=volunteer_id,
            payload=req.model_dump(exclude_none=True),
            priority="LOW",
        )
        return await self.repo.get_volunteer(ev.entity_id)

    async def list_volunteers(self) -> list[dict[str, Any]]:
        return await self.repo.list_volunteers()
