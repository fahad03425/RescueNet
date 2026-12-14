from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Optional

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from rescuenet.application.schemas import AckPayload, EventEnvelope, SyncSummaryResponse
from rescuenet.distributed.clocks import (
    lamport_receive,
    lamport_tick,
    vc_increment,
    vc_merge,
)
from rescuenet.distributed.conflict_resolution import ConflictResolver
from rescuenet.node.identity import NodeIdentity, TrustRegistry
from rescuenet.storage.database import DatabaseManager
from rescuenet.storage.models import (
    AcknowledgementRecord,
    ConflictRecord,
    EventRecord,
    MissingPersonRecord,
    NodeStateRecord,
    ProcessedMessageRecord,
    ResourceRecord,
    SOSRequestRecord,
    VolunteerRecord,
)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def compress_to_ranges(seq_numbers: list[int]) -> list[list[int]]:
    """Compress sorted positive integers into gap-aware contiguous [start, end] ranges."""
    if not seq_numbers:
        return []
    unique_sorted = sorted(set(seq_numbers))
    ranges: list[list[int]] = []
    start = prev = unique_sorted[0]
    for num in unique_sorted[1:]:
        if num == prev + 1:
            prev = num
        else:
            ranges.append([start, prev])
            start = prev = num
    ranges.append([start, prev])
    return ranges


def compute_missing_ranges(
    local_ranges: dict[str, list[list[int]]],
    remote_ranges: dict[str, list[list[int]]],
) -> dict[str, list[list[int]]]:
    """Return sequence ranges present in remote_ranges that are absent from local_ranges."""
    missing: dict[str, list[list[int]]] = {}
    for origin, r_intervals in remote_ranges.items():
        l_intervals = local_ranges.get(origin, [])
        l_idx = 0
        origin_missing: list[list[int]] = []
        for r_start, r_end in r_intervals:
            curr = r_start
            while l_idx < len(l_intervals) and l_intervals[l_idx][1] < curr:
                l_idx += 1
            scan_idx = l_idx
            while curr <= r_end and scan_idx < len(l_intervals):
                l_start, l_end = l_intervals[scan_idx]
                if l_start > r_end:
                    break
                if l_start > curr:
                    origin_missing.append([curr, min(r_end, l_start - 1)])
                curr = max(curr, l_end + 1)
                if l_end <= r_end:
                    scan_idx += 1
            if curr <= r_end:
                origin_missing.append([curr, r_end])
        if origin_missing:
            missing[origin] = origin_missing
    return missing


@dataclass
class IngestResult:
    accepted: bool
    is_duplicate: bool = False
    conflict_detected: bool = False
    reason: str = "ok"
    envelope: Optional[EventEnvelope] = None


class EventRepository:
    """Transactional event store, idempotent ingestion, and projected state queries."""

    def __init__(
        self,
        db: DatabaseManager,
        identity: NodeIdentity,
        trust_registry: TrustRegistry,
        require_signature: bool = True,
        default_ttl: int = 5,
    ) -> None:
        self.db = db
        self.identity = identity
        self.trust_registry = trust_registry
        self.require_signature = require_signature
        self.default_ttl = default_ttl
        self.node_id = identity.node_id

    async def initialize(self) -> None:
        await self.db.init_db()
        # Register our own identity in the trust registry
        self.trust_registry.register_node(
            self.node_id,
            self.identity.public_key_b64,
            self.identity.role,
        )
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                async with session.begin():
                    state = await session.get(NodeStateRecord, self.node_id)
                    if state is None:
                        session.add(
                            NodeStateRecord(
                                node_id=self.node_id,
                                last_sequence_number=0,
                                logical_clock=0,
                                vector_clock=json.dumps({}),
                            )
                        )

    async def get_clocks(self) -> tuple[int, int, dict[str, int]]:
        """Return (last_sequence_number, logical_clock, vector_clock)."""
        async with self.db.session_factory() as session:
            state = await session.get(NodeStateRecord, self.node_id)
            if state is None:
                return 0, 0, {}
            return state.last_sequence_number, state.logical_clock, json.loads(state.vector_clock)

    async def create_local_event(
        self,
        event_type: str,
        entity_id: Optional[str],
        payload: dict[str, Any],
        priority: str = "MEDIUM",
        ttl: Optional[int] = None,
    ) -> EventEnvelope:
        """Atomically allocate sequence number, update clocks, sign, store, and project."""
        if event_type == "SOS_STATUS_UPDATED" and self.identity.role != "RESPONDER":
            raise PermissionError("Only RESPONDER nodes are authorized to update SOS status.")

        now = utc_now_iso()
        effective_ttl = ttl if ttl is not None else self.default_ttl

        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                async with session.begin():
                    state = await session.get(NodeStateRecord, self.node_id)
                    if state is None:
                        state = NodeStateRecord(
                            node_id=self.node_id,
                            last_sequence_number=0,
                            logical_clock=0,
                            vector_clock="{}",
                        )
                        session.add(state)

                    seq = state.last_sequence_number + 1
                    l_clock = lamport_tick(state.logical_clock)
                    v_clock = vc_increment(json.loads(state.vector_clock), self.node_id)

                    state.last_sequence_number = seq
                    state.logical_clock = l_clock
                    state.vector_clock = json.dumps(v_clock, sort_keys=True)

                    event_id = f"{self.node_id}:{seq:06d}"
                    resolved_entity_id = entity_id or f"{event_type.lower()}_{self.node_id}_{seq:06d}"

                    envelope_data = {
                        "protocol_version": 1,
                        "event_id": event_id,
                        "origin_node": self.node_id,
                        "sequence_number": seq,
                        "event_type": event_type,
                        "entity_id": resolved_entity_id,
                        "priority": priority,
                        "timestamp": now,
                        "logical_clock": l_clock,
                        "vector_clock": v_clock,
                        "payload": payload,
                        "ttl": effective_ttl,
                        "origin_public_key": self.identity.public_key_b64,
                        "origin_role": self.identity.role,
                    }
                    envelope_data["signature"] = self.identity.sign_event(envelope_data)
                    envelope = EventEnvelope(**envelope_data)

                    session.add(self._envelope_to_record(envelope, now))
                    session.add(
                        ProcessedMessageRecord(
                            event_id=envelope.event_id,
                            processed_at=now,
                            source_node=self.node_id,
                        )
                    )
                    await self._apply_projection(session, envelope, now)
                    return envelope

    async def ingest_remote_event(
        self,
        envelope: EventEnvelope,
        source_node: str,
    ) -> IngestResult:
        """Validate, deduplicate, durably persist, and project a remotely received event."""
        if envelope.protocol_version != 1:
            return IngestResult(accepted=False, reason="unsupported_protocol_version")

        # Cryptographic origin verification
        if self.require_signature:
            pub_key = self.trust_registry.get_public_key(envelope.origin_node)
            if pub_key is None:
                if self.trust_registry.auto_trust and envelope.origin_public_key:
                    registered = self.trust_registry.register_node(
                        envelope.origin_node,
                        envelope.origin_public_key,
                        envelope.origin_role or "NODE",
                    )
                    if not registered:
                        return IngestResult(accepted=False, reason="public_key_mismatch")
                    pub_key = envelope.origin_public_key
                else:
                    return IngestResult(accepted=False, reason="untrusted_origin_node")
            if not NodeIdentity.verify_event_signature(envelope.model_dump(), pub_key):
                return IngestResult(accepted=False, reason="invalid_signature")

        # Authorization check for privileged SOS status updates
        if envelope.event_type == "SOS_STATUS_UPDATED":
            origin_role = self.trust_registry.get_role(envelope.origin_node)
            if origin_role != "RESPONDER":
                return IngestResult(accepted=False, reason="unauthorized_sos_status_update")

        now = utc_now_iso()
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                try:
                    async with session.begin():
                        existing = await session.get(ProcessedMessageRecord, envelope.event_id)
                        if existing is not None:
                            return IngestResult(
                                accepted=False,
                                is_duplicate=True,
                                reason="duplicate",
                                envelope=envelope,
                            )

                        state = await session.get(NodeStateRecord, self.node_id)
                        if state is None:
                            state = NodeStateRecord(
                                node_id=self.node_id,
                                last_sequence_number=0,
                                logical_clock=0,
                                vector_clock="{}",
                            )
                            session.add(state)

                        state.logical_clock = lamport_receive(
                            state.logical_clock, envelope.logical_clock
                        )
                        merged_vc = vc_merge(
                            json.loads(state.vector_clock), envelope.vector_clock
                        )
                        state.vector_clock = json.dumps(merged_vc, sort_keys=True)

                        session.add(self._envelope_to_record(envelope, now))
                        session.add(
                            ProcessedMessageRecord(
                                event_id=envelope.event_id,
                                processed_at=now,
                                source_node=source_node,
                            )
                        )
                        conflict = await self._apply_projection(session, envelope, now)
                        return IngestResult(
                            accepted=True,
                            is_duplicate=False,
                            conflict_detected=conflict,
                            reason="ok",
                            envelope=envelope,
                        )
                except IntegrityError:
                    return IngestResult(
                        accepted=False,
                        is_duplicate=True,
                        reason="duplicate",
                        envelope=envelope,
                    )

    @staticmethod
    def _envelope_to_record(envelope: EventEnvelope, received_at: str) -> EventRecord:
        return EventRecord(
            event_id=envelope.event_id,
            origin_node=envelope.origin_node,
            sequence_number=envelope.sequence_number,
            event_type=envelope.event_type,
            entity_id=envelope.entity_id,
            priority=envelope.priority,
            payload=json.dumps(envelope.payload, sort_keys=True),
            logical_clock=envelope.logical_clock,
            vector_clock=json.dumps(envelope.vector_clock, sort_keys=True),
            created_at=envelope.timestamp,
            received_at=received_at,
            ttl=envelope.ttl,
            signature=envelope.signature,
            origin_public_key=envelope.origin_public_key or "",
            origin_role=envelope.origin_role or "NODE",
        )

    @staticmethod
    def _record_to_envelope(rec: EventRecord) -> EventEnvelope:
        return EventEnvelope(
            protocol_version=1,
            event_id=rec.event_id,
            origin_node=rec.origin_node,
            sequence_number=rec.sequence_number,
            event_type=rec.event_type,  # type: ignore[arg-type]
            entity_id=rec.entity_id,
            priority=rec.priority,  # type: ignore[arg-type]
            timestamp=rec.created_at,
            logical_clock=rec.logical_clock,
            vector_clock=json.loads(rec.vector_clock),
            payload=json.loads(rec.payload),
            ttl=rec.ttl,
            signature=rec.signature,
            origin_public_key=rec.origin_public_key or None,
            origin_role=rec.origin_role or None,
        )

    async def _apply_projection(
        self,
        session: AsyncSession,
        ev: EventEnvelope,
        now: str,
    ) -> bool:
        """Apply an accepted event to its domain projection table. Returns True if conflict logged."""
        p = ev.payload
        conflict_logged = False

        if ev.event_type == "SOS_CREATED":
            existing = await session.get(SOSRequestRecord, ev.entity_id)
            if existing is None:
                session.add(
                    SOSRequestRecord(
                        sos_id=ev.entity_id,
                        event_id=ev.event_id,
                        origin_node=ev.origin_node,
                        description=p.get("description", ""),
                        latitude=float(p.get("latitude", 0.0)),
                        longitude=float(p.get("longitude", 0.0)),
                        people_affected=int(p.get("people_affected", 1)),
                        medical_required=1 if p.get("medical_required") else 0,
                        assistance_type=p.get("assistance_type", "RESCUE"),
                        priority=ev.priority,
                        status="OPEN",
                        last_logical_clock=ev.logical_clock,
                        last_vector_clock=json.dumps(ev.vector_clock, sort_keys=True),
                        updated_at=ev.timestamp,
                    )
                )

        elif ev.event_type == "SOS_STATUS_UPDATED":
            rec = await session.get(SOSRequestRecord, ev.entity_id)
            if rec is not None:
                existing_vc = json.loads(rec.last_vector_clock)
                decision = ConflictResolver.resolve_sos_status(
                    existing_vc=existing_vc,
                    incoming_vc=ev.vector_clock,
                    existing_status=rec.status,
                    incoming_status=p.get("status", rec.status),
                    existing_priority=rec.priority,
                    incoming_priority=p.get("priority"),
                )
                if decision.is_conflict:
                    conflict_logged = True
                    self._add_conflict(
                        session,
                        entity_type="SOS",
                        entity_id=ev.entity_id,
                        existing_event_id=rec.event_id,
                        incoming_event_id=ev.event_id,
                        existing_snap={"status": rec.status, "priority": rec.priority},
                        incoming_snap={"status": p.get("status"), "priority": p.get("priority")},
                        policy=decision.policy_name,
                        now=now,
                    )
                if decision.apply_update:
                    rec.status = decision.resolved_fields["status"]
                    rec.priority = decision.resolved_fields["priority"]
                    rec.event_id = ev.event_id
                    rec.last_logical_clock = max(rec.last_logical_clock, ev.logical_clock)
                    rec.last_vector_clock = json.dumps(
                        vc_merge(existing_vc, ev.vector_clock), sort_keys=True
                    )
                    rec.updated_at = ev.timestamp

        elif ev.event_type == "RESOURCE_REPORTED":
            existing = await session.get(ResourceRecord, ev.entity_id)
            if existing is None:
                session.add(
                    ResourceRecord(
                        resource_id=ev.entity_id,
                        location=p.get("location", "Unknown"),
                        resource_type=p.get("resource_type", "general"),
                        reported_quantity=int(p.get("reported_quantity", 0)),
                        allocated_quantity=int(p.get("allocated_quantity", 0)),
                        consumed_quantity=int(p.get("consumed_quantity", 0)),
                        unit=p.get("unit", "units"),
                        event_id=ev.event_id,
                        origin_node=ev.origin_node,
                        has_conflict=0,
                        last_logical_clock=ev.logical_clock,
                        last_vector_clock=json.dumps(ev.vector_clock, sort_keys=True),
                        updated_at=ev.timestamp,
                    )
                )

        elif ev.event_type == "RESOURCE_UPDATED":
            rec = await session.get(ResourceRecord, ev.entity_id)
            if rec is not None:
                existing_vc = json.loads(rec.last_vector_clock)
                existing_data = {
                    "location": rec.location,
                    "reported_quantity": rec.reported_quantity,
                    "allocated_quantity": rec.allocated_quantity,
                    "consumed_quantity": rec.consumed_quantity,
                    "unit": rec.unit,
                }
                incoming_data = {
                    "location": p.get("location") if p.get("location") is not None else rec.location,
                    "reported_quantity": (
                        int(p["reported_quantity"])
                        if p.get("reported_quantity") is not None
                        else rec.reported_quantity
                    ),
                    "allocated_quantity": (
                        int(p["allocated_quantity"])
                        if p.get("allocated_quantity") is not None
                        else rec.allocated_quantity
                    ),
                    "consumed_quantity": (
                        int(p["consumed_quantity"])
                        if p.get("consumed_quantity") is not None
                        else rec.consumed_quantity
                    ),
                    "unit": p.get("unit") if p.get("unit") is not None else rec.unit,
                }
                decision = ConflictResolver.resolve_resource_update(
                    existing_vc=existing_vc,
                    incoming_vc=ev.vector_clock,
                    existing_clock=rec.last_logical_clock,
                    incoming_clock=ev.logical_clock,
                    existing_origin=rec.origin_node,
                    incoming_origin=ev.origin_node,
                    existing_data=existing_data,
                    incoming_data=incoming_data,
                )
                if decision.is_conflict:
                    conflict_logged = True
                    rec.has_conflict = 1
                    self._add_conflict(
                        session,
                        entity_type="RESOURCE",
                        entity_id=ev.entity_id,
                        existing_event_id=rec.event_id,
                        incoming_event_id=ev.event_id,
                        existing_snap=existing_data,
                        incoming_snap=incoming_data,
                        policy=decision.policy_name,
                        now=now,
                    )
                if decision.apply_update:
                    rec.location = decision.resolved_fields["location"]
                    rec.reported_quantity = decision.resolved_fields["reported_quantity"]
                    rec.allocated_quantity = decision.resolved_fields["allocated_quantity"]
                    rec.consumed_quantity = decision.resolved_fields["consumed_quantity"]
                    rec.unit = decision.resolved_fields["unit"]
                    rec.event_id = ev.event_id
                    rec.origin_node = ev.origin_node
                    rec.last_logical_clock = max(rec.last_logical_clock, ev.logical_clock)
                    rec.updated_at = ev.timestamp
                # Always advance merged vector clock when concurrent/after so future causal edits supersede cleanly
                if decision.relation in ("AFTER", "CONCURRENT"):
                    rec.last_vector_clock = json.dumps(
                        vc_merge(existing_vc, ev.vector_clock), sort_keys=True
                    )

        elif ev.event_type == "VOLUNTEER_REGISTERED":
            existing = await session.get(VolunteerRecord, ev.entity_id)
            if existing is None:
                session.add(
                    VolunteerRecord(
                        volunteer_id=ev.entity_id,
                        name=p.get("name", "Volunteer"),
                        skills=p.get("skills", ""),
                        location=p.get("location", ""),
                        status=p.get("status", "AVAILABLE"),
                        contact=p.get("contact") or "",
                        event_id=ev.event_id,
                        origin_node=ev.origin_node,
                        last_logical_clock=ev.logical_clock,
                        last_vector_clock=json.dumps(ev.vector_clock, sort_keys=True),
                        updated_at=ev.timestamp,
                    )
                )

        elif ev.event_type == "VOLUNTEER_STATUS_CHANGED":
            rec = await session.get(VolunteerRecord, ev.entity_id)
            if rec is not None:
                existing_vc = json.loads(rec.last_vector_clock)
                incoming_data = {
                    "skills": p.get("skills") if p.get("skills") is not None else rec.skills,
                    "location": p.get("location") if p.get("location") is not None else rec.location,
                    "status": p.get("status") if p.get("status") is not None else rec.status,
                    "contact": p.get("contact") if p.get("contact") is not None else rec.contact,
                }
                decision = ConflictResolver.resolve_volunteer_update(
                    existing_vc=existing_vc,
                    incoming_vc=ev.vector_clock,
                    existing_clock=rec.last_logical_clock,
                    incoming_clock=ev.logical_clock,
                    existing_origin=rec.origin_node,
                    incoming_origin=ev.origin_node,
                    incoming_data=incoming_data,
                )
                if decision.is_conflict:
                    conflict_logged = True
                    self._add_conflict(
                        session,
                        entity_type="VOLUNTEER",
                        entity_id=ev.entity_id,
                        existing_event_id=rec.event_id,
                        incoming_event_id=ev.event_id,
                        existing_snap={"status": rec.status, "location": rec.location},
                        incoming_snap=incoming_data,
                        policy=decision.policy_name,
                        now=now,
                    )
                if decision.apply_update:
                    rec.skills = incoming_data["skills"]
                    rec.location = incoming_data["location"]
                    rec.status = incoming_data["status"]
                    rec.contact = incoming_data["contact"]
                    rec.event_id = ev.event_id
                    rec.origin_node = ev.origin_node
                    rec.last_logical_clock = max(rec.last_logical_clock, ev.logical_clock)
                    rec.updated_at = ev.timestamp
                if decision.relation in ("AFTER", "CONCURRENT"):
                    rec.last_vector_clock = json.dumps(
                        vc_merge(existing_vc, ev.vector_clock), sort_keys=True
                    )

        elif ev.event_type == "MISSING_PERSON_REPORTED":
            existing = await session.get(MissingPersonRecord, ev.entity_id)
            if existing is None:
                session.add(
                    MissingPersonRecord(
                        person_report_id=ev.entity_id,
                        person_name=p.get("person_name") or "",
                        description=p.get("description", ""),
                        last_seen_location=p.get("last_seen_location", ""),
                        last_seen_time=p.get("last_seen_time", ""),
                        status=p.get("status", "MISSING"),
                        event_id=ev.event_id,
                        origin_node=ev.origin_node,
                        has_conflict=0,
                        last_logical_clock=ev.logical_clock,
                        last_vector_clock=json.dumps(ev.vector_clock, sort_keys=True),
                        updated_at=ev.timestamp,
                    )
                )

        elif ev.event_type == "MISSING_PERSON_UPDATED":
            rec = await session.get(MissingPersonRecord, ev.entity_id)
            if rec is not None:
                existing_vc = json.loads(rec.last_vector_clock)
                incoming_data = {
                    "description": p.get("description") or rec.description,
                    "last_seen_location": p.get("last_seen_location") or rec.last_seen_location,
                    "last_seen_time": p.get("last_seen_time") or rec.last_seen_time,
                    "status": p.get("status") or rec.status,
                }
                decision = ConflictResolver.resolve_missing_person_update(
                    existing_vc=existing_vc,
                    incoming_vc=ev.vector_clock,
                    existing_clock=rec.last_logical_clock,
                    incoming_clock=ev.logical_clock,
                    existing_origin=rec.origin_node,
                    incoming_origin=ev.origin_node,
                    incoming_data=incoming_data,
                )
                if decision.is_conflict:
                    conflict_logged = True
                    rec.has_conflict = 1
                    self._add_conflict(
                        session,
                        entity_type="MISSING_PERSON",
                        entity_id=ev.entity_id,
                        existing_event_id=rec.event_id,
                        incoming_event_id=ev.event_id,
                        existing_snap={
                            "last_seen_location": rec.last_seen_location,
                            "status": rec.status,
                        },
                        incoming_snap=incoming_data,
                        policy=decision.policy_name,
                        now=now,
                    )
                if decision.apply_update:
                    rec.description = incoming_data["description"]
                    rec.last_seen_location = incoming_data["last_seen_location"]
                    rec.last_seen_time = incoming_data["last_seen_time"]
                    rec.status = incoming_data["status"]
                    rec.event_id = ev.event_id
                    rec.origin_node = ev.origin_node
                    rec.last_logical_clock = max(rec.last_logical_clock, ev.logical_clock)
                    rec.updated_at = ev.timestamp
                if decision.relation in ("AFTER", "CONCURRENT"):
                    rec.last_vector_clock = json.dumps(
                        vc_merge(existing_vc, ev.vector_clock), sort_keys=True
                    )

        return conflict_logged

    @staticmethod
    def _add_conflict(
        session: AsyncSession,
        entity_type: str,
        entity_id: str,
        existing_event_id: str,
        incoming_event_id: str,
        existing_snap: dict[str, Any],
        incoming_snap: dict[str, Any],
        policy: str,
        now: str,
    ) -> None:
        session.add(
            ConflictRecord(
                conflict_id=f"cfl_{uuid.uuid4().hex[:12]}",
                entity_type=entity_type,
                entity_id=entity_id,
                event_id_existing=existing_event_id,
                event_id_incoming=incoming_event_id,
                existing_snapshot=json.dumps(existing_snap, sort_keys=True),
                incoming_snapshot=json.dumps(incoming_snap, sort_keys=True),
                policy_applied=policy,
                status="OPEN",
                created_at=now,
            )
        )

    # ---- Anti-Entropy Summary & Retrieval ----

    async def get_event_summary(self) -> SyncSummaryResponse:
        async with self.db.session_factory() as session:
            rows = (
                await session.execute(
                    select(EventRecord.origin_node, EventRecord.sequence_number)
                )
            ).all()
            state = await session.get(NodeStateRecord, self.node_id)
            l_clock = state.logical_clock if state else 0

        by_origin: dict[str, list[int]] = {}
        for origin, seq in rows:
            by_origin.setdefault(origin, []).append(seq)

        origin_ranges = {origin: compress_to_ranges(seqs) for origin, seqs in sorted(by_origin.items())}
        return SyncSummaryResponse(
            node_id=self.node_id,
            total_events=len(rows),
            logical_clock=l_clock,
            origin_ranges=origin_ranges,
        )

    async def get_events_for_sync(
        self,
        event_ids: list[str],
        missing_ranges: dict[str, list[list[int]]],
        max_events: int = 50,
    ) -> tuple[list[EventEnvelope], bool]:
        """Fetch requested missing events ordered causally by (logical_clock, event_id)."""
        collected: list[EventRecord] = []
        seen_ids: set[str] = set()

        async with self.db.session_factory() as session:
            if event_ids:
                res = await session.execute(
                    select(EventRecord)
                    .where(EventRecord.event_id.in_(event_ids))
                    .order_by(EventRecord.logical_clock.asc(), EventRecord.event_id.asc())
                )
                for rec in res.scalars().all():
                    if rec.event_id not in seen_ids:
                        seen_ids.add(rec.event_id)
                        collected.append(rec)

            for origin, ranges in missing_ranges.items():
                for start_seq, end_seq in ranges:
                    res = await session.execute(
                        select(EventRecord)
                        .where(
                            EventRecord.origin_node == origin,
                            EventRecord.sequence_number >= start_seq,
                            EventRecord.sequence_number <= end_seq,
                        )
                        .order_by(EventRecord.sequence_number.asc())
                    )
                    for rec in res.scalars().all():
                        if rec.event_id not in seen_ids:
                            seen_ids.add(rec.event_id)
                            collected.append(rec)

        collected.sort(key=lambda r: (r.logical_clock, r.origin_node, r.sequence_number))
        has_more = len(collected) > max_events
        batch = [self._record_to_envelope(r) for r in collected[:max_events]]
        return batch, has_more

    async def get_all_event_ids(self) -> set[str]:
        async with self.db.session_factory() as session:
            res = await session.execute(select(EventRecord.event_id))
            return set(res.scalars().all())

    async def get_event_count(self) -> int:
        async with self.db.session_factory() as session:
            res = await session.execute(select(func.count(EventRecord.id)))
            return int(res.scalar_one())

    async def list_events(self, limit: int = 100) -> list[dict[str, Any]]:
        async with self.db.session_factory() as session:
            res = await session.execute(
                select(EventRecord).order_by(EventRecord.id.desc()).limit(limit)
            )
            return [self._record_to_envelope(r).model_dump() for r in res.scalars().all()]

    # ---- Acknowledgements ----

    async def record_acknowledgement(self, ack: AckPayload) -> bool:
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                try:
                    async with session.begin():
                        existing = await session.get(AcknowledgementRecord, ack.ack_id)
                        if existing is not None:
                            return False
                        session.add(
                            AcknowledgementRecord(
                                ack_id=ack.ack_id,
                                event_id=ack.event_id,
                                acknowledging_node=ack.acknowledging_node,
                                acknowledgement_type=ack.acknowledgement_type,
                                timestamp=ack.timestamp,
                            )
                        )
                        return True
                except IntegrityError:
                    return False

    async def list_acknowledgements(self, event_id: Optional[str] = None) -> list[dict[str, Any]]:
        async with self.db.session_factory() as session:
            stmt = select(AcknowledgementRecord).order_by(AcknowledgementRecord.timestamp.desc())
            if event_id:
                stmt = stmt.where(AcknowledgementRecord.event_id == event_id)
            res = await session.execute(stmt.limit(200))
            return [
                {
                    "ack_id": r.ack_id,
                    "event_id": r.event_id,
                    "acknowledging_node": r.acknowledging_node,
                    "acknowledgement_type": r.acknowledgement_type,
                    "timestamp": r.timestamp,
                }
                for r in res.scalars().all()
            ]

    # ---- Domain Queries ----

    async def list_sos(self) -> list[dict[str, Any]]:
        async with self.db.session_factory() as session:
            res = await session.execute(
                select(SOSRequestRecord).order_by(SOSRequestRecord.updated_at.desc())
            )
            return [self._sos_to_dict(r) for r in res.scalars().all()]

    async def get_sos(self, sos_id: str) -> Optional[dict[str, Any]]:
        async with self.db.session_factory() as session:
            rec = await session.get(SOSRequestRecord, sos_id)
            return self._sos_to_dict(rec) if rec else None

    @staticmethod
    def _sos_to_dict(r: SOSRequestRecord) -> dict[str, Any]:
        return {
            "sos_id": r.sos_id,
            "event_id": r.event_id,
            "origin_node": r.origin_node,
            "description": r.description,
            "latitude": r.latitude,
            "longitude": r.longitude,
            "people_affected": r.people_affected,
            "medical_required": bool(r.medical_required),
            "assistance_type": r.assistance_type,
            "priority": r.priority,
            "status": r.status,
            "logical_clock": r.last_logical_clock,
            "vector_clock": json.loads(r.last_vector_clock),
            "updated_at": r.updated_at,
        }

    async def list_resources(self) -> list[dict[str, Any]]:
        async with self.db.session_factory() as session:
            res = await session.execute(
                select(ResourceRecord).order_by(ResourceRecord.updated_at.desc())
            )
            return [self._resource_to_dict(r) for r in res.scalars().all()]

    async def get_resource(self, resource_id: str) -> Optional[dict[str, Any]]:
        async with self.db.session_factory() as session:
            rec = await session.get(ResourceRecord, resource_id)
            return self._resource_to_dict(rec) if rec else None

    @staticmethod
    def _resource_to_dict(r: ResourceRecord) -> dict[str, Any]:
        return {
            "resource_id": r.resource_id,
            "location": r.location,
            "resource_type": r.resource_type,
            "reported_quantity": r.reported_quantity,
            "allocated_quantity": r.allocated_quantity,
            "consumed_quantity": r.consumed_quantity,
            "available_quantity": max(
                0, r.reported_quantity - r.allocated_quantity - r.consumed_quantity
            ),
            "unit": r.unit,
            "event_id": r.event_id,
            "origin_node": r.origin_node,
            "has_conflict": bool(r.has_conflict),
            "logical_clock": r.last_logical_clock,
            "vector_clock": json.loads(r.last_vector_clock),
            "updated_at": r.updated_at,
        }

    async def list_volunteers(self) -> list[dict[str, Any]]:
        async with self.db.session_factory() as session:
            res = await session.execute(
                select(VolunteerRecord).order_by(VolunteerRecord.updated_at.desc())
            )
            return [self._volunteer_to_dict(r) for r in res.scalars().all()]

    async def get_volunteer(self, volunteer_id: str) -> Optional[dict[str, Any]]:
        async with self.db.session_factory() as session:
            rec = await session.get(VolunteerRecord, volunteer_id)
            return self._volunteer_to_dict(rec) if rec else None

    @staticmethod
    def _volunteer_to_dict(r: VolunteerRecord) -> dict[str, Any]:
        return {
            "volunteer_id": r.volunteer_id,
            "name": r.name,
            "skills": r.skills,
            "location": r.location,
            "status": r.status,
            "contact": r.contact,
            "event_id": r.event_id,
            "origin_node": r.origin_node,
            "logical_clock": r.last_logical_clock,
            "vector_clock": json.loads(r.last_vector_clock),
            "updated_at": r.updated_at,
        }

    async def list_missing_persons(self) -> list[dict[str, Any]]:
        async with self.db.session_factory() as session:
            res = await session.execute(
                select(MissingPersonRecord).order_by(MissingPersonRecord.updated_at.desc())
            )
            return [self._missing_to_dict(r) for r in res.scalars().all()]

    async def get_missing_person(self, report_id: str) -> Optional[dict[str, Any]]:
        async with self.db.session_factory() as session:
            rec = await session.get(MissingPersonRecord, report_id)
            return self._missing_to_dict(rec) if rec else None

    @staticmethod
    def _missing_to_dict(r: MissingPersonRecord) -> dict[str, Any]:
        return {
            "person_report_id": r.person_report_id,
            "person_name": r.person_name,
            "description": r.description,
            "last_seen_location": r.last_seen_location,
            "last_seen_time": r.last_seen_time,
            "status": r.status,
            "event_id": r.event_id,
            "origin_node": r.origin_node,
            "has_conflict": bool(r.has_conflict),
            "logical_clock": r.last_logical_clock,
            "vector_clock": json.loads(r.last_vector_clock),
            "updated_at": r.updated_at,
        }

    async def list_conflicts(self) -> list[dict[str, Any]]:
        async with self.db.session_factory() as session:
            res = await session.execute(
                select(ConflictRecord).order_by(ConflictRecord.created_at.desc())
            )
            return [
                {
                    "conflict_id": r.conflict_id,
                    "entity_type": r.entity_type,
                    "entity_id": r.entity_id,
                    "event_id_existing": r.event_id_existing,
                    "event_id_incoming": r.event_id_incoming,
                    "existing_snapshot": json.loads(r.existing_snapshot),
                    "incoming_snapshot": json.loads(r.incoming_snapshot),
                    "policy_applied": r.policy_applied,
                    "status": r.status,
                    "created_at": r.created_at,
                }
                for r in res.scalars().all()
            ]

    async def mark_conflict_resolved(self, conflict_id: str) -> bool:
        async with self.db.write_lock:
            async with self.db.session_factory() as session:
                async with session.begin():
                    rec = await session.get(ConflictRecord, conflict_id)
                    if rec is None:
                        return False
                    rec.status = "RESOLVED"
                    if rec.entity_type == "RESOURCE":
                        res_rec = await session.get(ResourceRecord, rec.entity_id)
                        if res_rec:
                            res_rec.has_conflict = 0
                    elif rec.entity_type == "MISSING_PERSON":
                        mp_rec = await session.get(MissingPersonRecord, rec.entity_id)
                        if mp_rec:
                            mp_rec.has_conflict = 0
                    return True
