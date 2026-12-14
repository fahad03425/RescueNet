from __future__ import annotations

from typing import Any, Optional

from rescuenet.application.event_service import EventService
from rescuenet.application.schemas import (
    MissingPersonCreateRequest,
    MissingPersonUpdateRequest,
)


class MissingPersonService:
    def __init__(self, event_service: EventService) -> None:
        self.event_service = event_service
        self.repo = event_service.repository

    async def report_missing_person(self, req: MissingPersonCreateRequest) -> dict[str, Any]:
        ev = await self.event_service.publish_local_event(
            event_type="MISSING_PERSON_REPORTED",
            entity_id=None,
            payload=req.model_dump(),
            priority="HIGH",
        )
        record = await self.repo.get_missing_person(ev.entity_id)
        return record or {"person_report_id": ev.entity_id, "event_id": ev.event_id}

    async def update_missing_person(
        self, report_id: str, req: MissingPersonUpdateRequest
    ) -> Optional[dict[str, Any]]:
        existing = await self.repo.get_missing_person(report_id)
        if existing is None:
            return None
        ev = await self.event_service.publish_local_event(
            event_type="MISSING_PERSON_UPDATED",
            entity_id=report_id,
            payload=req.model_dump(exclude_none=True),
            priority="HIGH",
        )
        return await self.repo.get_missing_person(ev.entity_id)

    async def list_missing_persons(self) -> list[dict[str, Any]]:
        return await self.repo.list_missing_persons()
