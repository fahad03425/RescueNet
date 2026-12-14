from __future__ import annotations

from typing import Any, Awaitable, Callable, Optional

from rescuenet.application.schemas import EventEnvelope
from rescuenet.distributed.metrics import NodeMetrics
from rescuenet.storage.event_repository import EventRepository

EventDisseminateCallback = Callable[[EventEnvelope], Awaitable[None]]
EventBroadcastUICallback = Callable[[str, dict[str, Any]], Awaitable[None]]


class EventService:
    """Coordinates local event creation, metrics, WebSocket UI notification, and gossip handoff."""

    def __init__(
        self,
        repository: EventRepository,
        metrics: NodeMetrics,
        on_disseminate: Optional[EventDisseminateCallback] = None,
        on_ui_notify: Optional[EventBroadcastUICallback] = None,
    ) -> None:
        self.repository = repository
        self.metrics = metrics
        self.on_disseminate = on_disseminate
        self.on_ui_notify = on_ui_notify

    async def publish_local_event(
        self,
        event_type: str,
        entity_id: Optional[str],
        payload: dict[str, Any],
        priority: str = "MEDIUM",
    ) -> EventEnvelope:
        envelope = await self.repository.create_local_event(
            event_type=event_type,
            entity_id=entity_id,
            payload=payload,
            priority=priority,
        )
        self.metrics.events_created_local += 1
        if self.on_ui_notify:
            await self.on_ui_notify("event_created", envelope.model_dump())
        if self.on_disseminate:
            await self.on_disseminate(envelope)
        return envelope
