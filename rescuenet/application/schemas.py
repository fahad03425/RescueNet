from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, Field

EventType = Literal[
    "SOS_CREATED",
    "SOS_STATUS_UPDATED",
    "RESOURCE_REPORTED",
    "RESOURCE_UPDATED",
    "VOLUNTEER_REGISTERED",
    "VOLUNTEER_STATUS_CHANGED",
    "MISSING_PERSON_REPORTED",
    "MISSING_PERSON_UPDATED",
]

PriorityLevel = Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
SOSStatus = Literal["OPEN", "IN_PROGRESS", "RESOLVED"]
PeerStatus = Literal["ONLINE", "SUSPECTED", "UNAVAILABLE", "RECOVERING"]
AckType = Literal["RELAYED", "RECEIVED", "HANDLED"]


class EventEnvelope(BaseModel):
    """Unified logical event envelope shared identically across Wi-Fi and BLE."""

    protocol_version: int = 1
    event_id: str
    origin_node: str
    sequence_number: int
    event_type: EventType
    entity_id: str
    priority: PriorityLevel = "MEDIUM"
    timestamp: str
    logical_clock: int
    vector_clock: dict[str, int] = Field(default_factory=dict)
    payload: dict[str, Any] = Field(default_factory=dict)
    ttl: int = 5
    signature: str = ""
    origin_public_key: Optional[str] = None
    origin_role: Optional[str] = None


# ---- Application API Request/Response Models ----


class SOSCreateRequest(BaseModel):
    description: str = Field(min_length=1, max_length=1000)
    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    people_affected: int = Field(default=1, ge=1)
    medical_required: bool = False
    assistance_type: str = "RESCUE"
    priority: PriorityLevel = "CRITICAL"


class SOSStatusUpdateRequest(BaseModel):
    status: SOSStatus
    priority: Optional[PriorityLevel] = None
    notes: Optional[str] = None


class ResourceCreateRequest(BaseModel):
    location: str = Field(min_length=1, max_length=255)
    resource_type: str = Field(min_length=1, max_length=100)
    reported_quantity: int = Field(ge=0)
    allocated_quantity: int = Field(default=0, ge=0)
    consumed_quantity: int = Field(default=0, ge=0)
    unit: str = Field(default="units", max_length=50)
    notes: Optional[str] = None


class ResourceUpdateRequest(BaseModel):
    reported_quantity: Optional[int] = Field(default=None, ge=0)
    allocated_quantity: Optional[int] = Field(default=None, ge=0)
    consumed_quantity: Optional[int] = Field(default=None, ge=0)
    location: Optional[str] = None
    unit: Optional[str] = None
    notes: Optional[str] = None


class VolunteerCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=200)
    skills: str = Field(min_length=1, max_length=500)
    location: str = Field(min_length=1, max_length=255)
    status: Literal["AVAILABLE", "BUSY", "OFFLINE"] = "AVAILABLE"
    contact: Optional[str] = None


class VolunteerUpdateRequest(BaseModel):
    skills: Optional[str] = None
    location: Optional[str] = None
    status: Optional[Literal["AVAILABLE", "BUSY", "OFFLINE"]] = None
    contact: Optional[str] = None


class MissingPersonCreateRequest(BaseModel):
    description: str = Field(min_length=1, max_length=1000)
    last_seen_location: str = Field(min_length=1, max_length=255)
    last_seen_time: str = Field(min_length=1, max_length=100)
    person_name: Optional[str] = None
    status: Literal["MISSING", "SIGHTED", "FOUND"] = "MISSING"


class MissingPersonUpdateRequest(BaseModel):
    description: Optional[str] = None
    last_seen_location: Optional[str] = None
    last_seen_time: Optional[str] = None
    status: Optional[Literal["MISSING", "SIGHTED", "FOUND"]] = None


# ---- Internal P2P Distributed Communication Models ----


class HelloPayload(BaseModel):
    node_id: str
    node_name: str
    role: str = "NODE"
    public_key: str
    wifi_url: Optional[str] = None
    ble_address: Optional[str] = None
    transports: list[str] = Field(default_factory=lambda: ["wifi"])
    logical_clock: int = 0
    timestamp: str


class HeartbeatPayload(BaseModel):
    node_id: str
    sequence_number: int
    logical_clock: int
    timestamp: str
    transports: list[str] = Field(default_factory=lambda: ["wifi"])
    event_count: int = 0


class EventPushPayload(BaseModel):
    sender_node: str
    transport: Literal["wifi", "ble"] = "wifi"
    event: EventEnvelope


class AckPayload(BaseModel):
    ack_id: str
    event_id: str
    acknowledging_node: str
    acknowledgement_type: AckType
    timestamp: str


class SyncSummaryResponse(BaseModel):
    node_id: str
    total_events: int
    logical_clock: int
    # Per-origin contiguous sequence intervals: {"NODE_A": [[1, 80], [83, 85]]}
    origin_ranges: dict[str, list[list[int]]] = Field(default_factory=dict)


class SyncRequestPayload(BaseModel):
    requester_node: str
    event_ids: list[str] = Field(default_factory=list)
    missing_ranges: dict[str, list[list[int]]] = Field(default_factory=dict)
    max_events: int = 50


class SyncBatchResponse(BaseModel):
    sender_node: str
    events: list[EventEnvelope] = Field(default_factory=list)
    has_more: bool = False


class FaultInjectionUpdate(BaseModel):
    wifi_disabled: Optional[bool] = None
    ble_disabled: Optional[bool] = None
    block_peer: Optional[str] = None
    unblock_peer: Optional[str] = None
    clear_blocked_peers: bool = False
    artificial_latency_ms: Optional[float] = None
    packet_drop_rate: Optional[float] = None
