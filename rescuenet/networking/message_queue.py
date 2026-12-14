from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import func, select

from rescuenet.application.schemas import EventEnvelope
from rescuenet.storage.database import DatabaseManager
from rescuenet.storage.models import PendingMessageRecord

ACTIVE_STATUSES = ("CREATED", "QUEUED", "SENT")


def _iso_after(seconds: float) -> str:
    return (
        (datetime.now(timezone.utc) + timedelta(seconds=seconds))
        .isoformat()
        .replace("+00:00", "Z")
    )


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


class PersistentMessageQueue:
    """SQLite-backed store-and-forward delivery queue with capped exponential backoff (Section 13)."""

    def __init__(
        self,
        db: DatabaseManager,
        base_backoff_sec: float = 2.0,
        max_backoff_sec: float = 60.0,
        expiry_sec: float = 3600.0,
    ) -> None:
        self.db = db
        self.base_backoff_sec = base_backoff_sec
        self.max_backoff_sec = max_backoff_sec
        self.expiry_sec = expiry_sec

    async def enqueue(
        self,
        envelope: EventEnvelope,
        destination: str = "BROADCAST",
        exclude_sender: str = "",
        initial_delay_sec: float = 0.0,
    ) -> str:
        msg_id = f"msg_{envelope.event_id}_{destination}_{uuid.uuid4().hex[:8]}"
        now = _now_iso()
        next_retry = _iso_after(initial_delay_sec)
        expires_at = _iso_after(self.expiry_sec)
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                async with session.begin():
                    session.add(
                        PendingMessageRecord(
                            message_id=msg_id,
                            event_id=envelope.event_id,
                            destination=destination,
                            exclude_sender=exclude_sender,
                            payload=json.dumps(envelope.model_dump()),
                            retry_count=0,
                            next_retry=next_retry,
                            expires_at=expires_at,
                            status="QUEUED",
                            created_at=now,
                        )
                    )
        return msg_id

    async def mark_status(self, message_id: str, status: str) -> None:
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                async with session.begin():
                    rec = await session.get(PendingMessageRecord, message_id)
                    if rec is not None:
                        rec.status = status

    async def mark_acknowledged(self, event_id: str, peer_id: str, ack_type: str) -> None:
        target_status = "RELAYED" if ack_type == "RELAYED" else "ACKNOWLEDGED"
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                async with session.begin():
                    res = await session.execute(
                        select(PendingMessageRecord).where(
                            PendingMessageRecord.event_id == event_id,
                            PendingMessageRecord.status.in_(("CREATED", "QUEUED", "SENT", "RELAYED")),
                        )
                    )
                    for rec in res.scalars().all():
                        if rec.destination in (peer_id, "BROADCAST"):
                            rec.status = target_status

    async def schedule_retry(self, message_id: str) -> str:
        now = _now_iso()
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                async with session.begin():
                    rec = await session.get(PendingMessageRecord, message_id)
                    if rec is None:
                        return "MISSING"
                    if now >= rec.expires_at:
                        rec.status = "EXPIRED"
                        return "EXPIRED"
                    rec.retry_count += 1
                    delay = min(
                        self.base_backoff_sec * (2 ** (rec.retry_count - 1)),
                        self.max_backoff_sec,
                    )
                    rec.next_retry = _iso_after(delay)
                    rec.status = "QUEUED"
                    return "QUEUED"

    async def get_due_messages(self, limit: int = 50) -> list[dict[str, Any]]:
        now = _now_iso()
        async with self.db.session_factory() as session:
            res = await session.execute(
                select(PendingMessageRecord)
                .where(
                    PendingMessageRecord.status.in_(ACTIVE_STATUSES),
                    PendingMessageRecord.next_retry <= now,
                )
                .order_by(PendingMessageRecord.next_retry.asc())
                .limit(limit)
            )
            items = []
            for rec in res.scalars().all():
                items.append(
                    {
                        "message_id": rec.message_id,
                        "event_id": rec.event_id,
                        "destination": rec.destination,
                        "exclude_sender": rec.exclude_sender,
                        "envelope": EventEnvelope(**json.loads(rec.payload)),
                        "retry_count": rec.retry_count,
                        "expires_at": rec.expires_at,
                        "status": rec.status,
                    }
                )
            return items

    async def list_pending(self, limit: int = 100) -> list[dict[str, Any]]:
        async with self.db.session_factory() as session:
            res = await session.execute(
                select(PendingMessageRecord)
                .where(PendingMessageRecord.status.in_(ACTIVE_STATUSES))
                .order_by(PendingMessageRecord.created_at.desc())
                .limit(limit)
            )
            return [
                {
                    "message_id": r.message_id,
                    "event_id": r.event_id,
                    "destination": r.destination,
                    "retry_count": r.retry_count,
                    "next_retry": r.next_retry,
                    "expires_at": r.expires_at,
                    "status": r.status,
                }
                for r in res.scalars().all()
            ]

    async def count_active(self) -> int:
        async with self.db.session_factory() as session:
            res = await session.execute(
                select(func.count(PendingMessageRecord.message_id)).where(
                    PendingMessageRecord.status.in_(ACTIVE_STATUSES)
                )
            )
            return int(res.scalar_one())
