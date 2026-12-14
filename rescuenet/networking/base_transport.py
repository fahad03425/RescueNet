from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Optional

from rescuenet.application.schemas import AckPayload, EventEnvelope


@dataclass
class PeerInfo:
    """Local view of a discovered peer node."""

    node_id: str
    name: str
    role: str = "NODE"
    public_key: str = ""
    wifi_url: str = ""
    ble_address: str = ""
    transports: list[str] = field(default_factory=lambda: ["wifi"])
    last_seen: str = ""
    last_seen_monotonic: float = 0.0
    status: str = "ONLINE"

    def to_dict(self) -> dict[str, Any]:
        return {
            "node_id": self.node_id,
            "name": self.name,
            "role": self.role,
            "public_key": self.public_key,
            "wifi_url": self.wifi_url,
            "ble_address": self.ble_address,
            "transports": list(self.transports),
            "last_seen": self.last_seen,
            "status": self.status,
        }


class TransportAdapter(ABC):
    """Common interface implemented by Wi-Fi, real BLE, and simulated BLE adapters."""

    name: str = "base"

    @abstractmethod
    async def start(self) -> None:
        ...

    @abstractmethod
    async def stop(self) -> None:
        ...

    @abstractmethod
    def is_available(self) -> bool:
        ...

    @abstractmethod
    def can_reach(self, peer: PeerInfo) -> bool:
        ...

    @abstractmethod
    async def send_event(
        self, peer: PeerInfo, envelope: EventEnvelope, sender_node: str
    ) -> tuple[bool, Optional[dict[str, Any]]]:
        ...

    @abstractmethod
    async def send_ack(self, peer: PeerInfo, ack: AckPayload) -> bool:
        ...
