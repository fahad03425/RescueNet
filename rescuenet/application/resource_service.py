from __future__ import annotations

from typing import Any, Optional

from rescuenet.application.event_service import EventService
from rescuenet.application.schemas import ResourceCreateRequest, ResourceUpdateRequest


class ResourceService:
    def __init__(self, event_service: EventService) -> None:
        self.event_service = event_service
        self.repo = event_service.repository

    async def create_resource(self, req: ResourceCreateRequest) -> dict[str, Any]:
        ev = await self.event_service.publish_local_event(
            event_type="RESOURCE_REPORTED",
            entity_id=None,
            payload=req.model_dump(),
            priority="MEDIUM",
        )
        record = await self.repo.get_resource(ev.entity_id)
        return record or {"resource_id": ev.entity_id, "event_id": ev.event_id}

    async def update_resource(
        self, resource_id: str, req: ResourceUpdateRequest
    ) -> Optional[dict[str, Any]]:
        existing = await self.repo.get_resource(resource_id)
        if existing is None:
            return None
        ev = await self.event_service.publish_local_event(
            event_type="RESOURCE_UPDATED",
            entity_id=resource_id,
            payload=req.model_dump(exclude_none=True),
            priority="MEDIUM",
        )
        return await self.repo.get_resource(ev.entity_id)

    async def list_resources(self) -> list[dict[str, Any]]:
        return await self.repo.list_resources()

    async def get_resource(self, resource_id: str) -> Optional[dict[str, Any]]:
        return await self.repo.get_resource(resource_id)
