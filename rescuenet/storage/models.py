from __future__ import annotations

from sqlalchemy import Index, Integer, Float, String, Text, UniqueConstraint
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class NodeStateRecord(Base):
    """Persistent local sequence counter and clocks surviving node restarts."""

    __tablename__ = "node_state"

    node_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    last_sequence_number: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    logical_clock: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    vector_clock: Mapped[str] = mapped_column(Text, default="{}", nullable=False)


class NodeRecord(Base):
    """Known peers discovered over Wi-Fi or BLE (Section 17.1: Nodes)."""

    __tablename__ = "nodes"

    node_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    role: Mapped[str] = mapped_column(String(32), default="NODE", nullable=False)
    public_key: Mapped[str] = mapped_column(Text, default="", nullable=False)
    wifi_url: Mapped[str] = mapped_column(String(255), default="", nullable=False)
    ble_address: Mapped[str] = mapped_column(String(255), default="", nullable=False)
    transports: Mapped[str] = mapped_column(Text, default='["wifi"]', nullable=False)
    last_seen: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), default="ONLINE", nullable=False)


class EventRecord(Base):
    """Append-only replicated event log (Section 17.1: Events)."""

    __tablename__ = "events"
    __table_args__ = (
        UniqueConstraint("event_id", name="uq_events_event_id"),
        Index("ix_events_origin_seq", "origin_node", "sequence_number"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    event_id: Mapped[str] = mapped_column(String(192), nullable=False)
    origin_node: Mapped[str] = mapped_column(String(128), nullable=False)
    sequence_number: Mapped[int] = mapped_column(Integer, nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    entity_id: Mapped[str] = mapped_column(String(192), nullable=False, index=True)
    priority: Mapped[str] = mapped_column(String(32), nullable=False)
    payload: Mapped[str] = mapped_column(Text, nullable=False)
    logical_clock: Mapped[int] = mapped_column(Integer, nullable=False)
    vector_clock: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[str] = mapped_column(String(64), nullable=False)
    received_at: Mapped[str] = mapped_column(String(64), nullable=False)
    ttl: Mapped[int] = mapped_column(Integer, nullable=False)
    signature: Mapped[str] = mapped_column(Text, default="", nullable=False)
    origin_public_key: Mapped[str] = mapped_column(Text, default="", nullable=False)
    origin_role: Mapped[str] = mapped_column(String(32), default="NODE", nullable=False)


class SOSRequestRecord(Base):
    """Projected SOS requests (Section 17.1: SOS Requests)."""

    __tablename__ = "sos_requests"

    sos_id: Mapped[str] = mapped_column(String(192), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(192), nullable=False)
    origin_node: Mapped[str] = mapped_column(String(128), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    latitude: Mapped[float] = mapped_column(Float, nullable=False)
    longitude: Mapped[float] = mapped_column(Float, nullable=False)
    people_affected: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    medical_required: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    assistance_type: Mapped[str] = mapped_column(String(64), default="RESCUE", nullable=False)
    priority: Mapped[str] = mapped_column(String(32), default="CRITICAL", nullable=False)
    status: Mapped[str] = mapped_column(String(32), default="OPEN", nullable=False)
    last_logical_clock: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_vector_clock: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    updated_at: Mapped[str] = mapped_column(String(64), nullable=False)


class ResourceRecord(Base):
    """Projected resources (Section 17.1: Resources)."""

    __tablename__ = "resources"

    resource_id: Mapped[str] = mapped_column(String(192), primary_key=True)
    location: Mapped[str] = mapped_column(String(255), nullable=False)
    resource_type: Mapped[str] = mapped_column(String(100), nullable=False)
    reported_quantity: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    allocated_quantity: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    consumed_quantity: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    unit: Mapped[str] = mapped_column(String(50), default="units", nullable=False)
    event_id: Mapped[str] = mapped_column(String(192), nullable=False)
    origin_node: Mapped[str] = mapped_column(String(128), nullable=False)
    has_conflict: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_logical_clock: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_vector_clock: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    updated_at: Mapped[str] = mapped_column(String(64), nullable=False)


class VolunteerRecord(Base):
    """Projected volunteers (Section 17.1: Volunteers)."""

    __tablename__ = "volunteers"

    volunteer_id: Mapped[str] = mapped_column(String(192), primary_key=True)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    skills: Mapped[str] = mapped_column(Text, nullable=False)
    location: Mapped[str] = mapped_column(String(255), nullable=False)
    status: Mapped[str] = mapped_column(String(32), default="AVAILABLE", nullable=False)
    contact: Mapped[str] = mapped_column(String(200), default="", nullable=False)
    event_id: Mapped[str] = mapped_column(String(192), nullable=False)
    origin_node: Mapped[str] = mapped_column(String(128), nullable=False)
    last_logical_clock: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_vector_clock: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    updated_at: Mapped[str] = mapped_column(String(64), nullable=False)


class MissingPersonRecord(Base):
    """Projected missing-person reports (Section 17.1: Missing Persons)."""

    __tablename__ = "missing_persons"

    person_report_id: Mapped[str] = mapped_column(String(192), primary_key=True)
    person_name: Mapped[str] = mapped_column(String(200), default="", nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    last_seen_location: Mapped[str] = mapped_column(String(255), nullable=False)
    last_seen_time: Mapped[str] = mapped_column(String(100), nullable=False)
    status: Mapped[str] = mapped_column(String(32), default="MISSING", nullable=False)
    event_id: Mapped[str] = mapped_column(String(192), nullable=False)
    origin_node: Mapped[str] = mapped_column(String(128), nullable=False)
    has_conflict: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_logical_clock: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    last_vector_clock: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    updated_at: Mapped[str] = mapped_column(String(64), nullable=False)


class ProcessedMessageRecord(Base):
    """Idempotent deduplication registry (Section 17.1: Processed Messages)."""

    __tablename__ = "processed_messages"

    event_id: Mapped[str] = mapped_column(String(192), primary_key=True)
    processed_at: Mapped[str] = mapped_column(String(64), nullable=False)
    source_node: Mapped[str] = mapped_column(String(128), nullable=False)


class PendingMessageRecord(Base):
    """Persistent store-and-forward outgoing queue (Section 17.1: Pending Messages)."""

    __tablename__ = "pending_messages"
    __table_args__ = (Index("ix_pending_status_retry", "status", "next_retry"),)

    message_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(192), nullable=False, index=True)
    destination: Mapped[str] = mapped_column(String(128), default="BROADCAST", nullable=False)
    exclude_sender: Mapped[str] = mapped_column(String(128), default="", nullable=False)
    payload: Mapped[str] = mapped_column(Text, nullable=False)
    retry_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    next_retry: Mapped[str] = mapped_column(String(64), nullable=False)
    expires_at: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), default="QUEUED", nullable=False)
    created_at: Mapped[str] = mapped_column(String(64), nullable=False)


class AcknowledgementRecord(Base):
    """Tracks RELAYED, RECEIVED, and HANDLED acknowledgements (Section 17.1: Acknowledgements)."""

    __tablename__ = "acknowledgements"

    ack_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(192), nullable=False, index=True)
    acknowledging_node: Mapped[str] = mapped_column(String(128), nullable=False)
    acknowledgement_type: Mapped[str] = mapped_column(String(32), nullable=False)
    timestamp: Mapped[str] = mapped_column(String(64), nullable=False)


class PeerSynchronizationRecord(Base):
    """Per-peer anti-entropy sync metadata (Section 17.1: Peer Synchronization)."""

    __tablename__ = "peer_synchronization"

    peer_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    last_sync: Mapped[str] = mapped_column(String(64), nullable=False)
    sync_status: Mapped[str] = mapped_column(String(32), default="IDLE", nullable=False)
    summary: Mapped[str] = mapped_column(Text, default="{}", nullable=False)


class ConflictRecord(Base):
    """Audit log of concurrent updates detected via vector clocks."""

    __tablename__ = "conflicts"

    conflict_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    entity_type: Mapped[str] = mapped_column(String(64), nullable=False)
    entity_id: Mapped[str] = mapped_column(String(192), nullable=False, index=True)
    event_id_existing: Mapped[str] = mapped_column(String(192), nullable=False)
    event_id_incoming: Mapped[str] = mapped_column(String(192), nullable=False)
    existing_snapshot: Mapped[str] = mapped_column(Text, nullable=False)
    incoming_snapshot: Mapped[str] = mapped_column(Text, nullable=False)
    policy_applied: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(32), default="OPEN", nullable=False)
    created_at: Mapped[str] = mapped_column(String(64), nullable=False)
