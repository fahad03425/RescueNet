from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass, field


@dataclass
class FaultInjector:
    """Runtime fault injection controls for live demos and automated PDC tests."""

    wifi_disabled: bool = False
    ble_disabled: bool = False
    blocked_peers: set[str] = field(default_factory=set)
    artificial_latency_ms: float = 0.0
    packet_drop_rate: float = 0.0

    def is_peer_blocked(self, peer_id: str | None) -> bool:
        if not peer_id:
            return False
        return peer_id in self.blocked_peers

    def should_drop_packet(self) -> bool:
        if self.packet_drop_rate <= 0.0:
            return False
        return random.random() < self.packet_drop_rate

    async def maybe_delay(self) -> None:
        if self.artificial_latency_ms > 0:
            await asyncio.sleep(self.artificial_latency_ms / 1000.0)

    def to_dict(self) -> dict:
        return {
            "wifi_disabled": self.wifi_disabled,
            "ble_disabled": self.ble_disabled,
            "blocked_peers": sorted(self.blocked_peers),
            "artificial_latency_ms": self.artificial_latency_ms,
            "packet_drop_rate": self.packet_drop_rate,
        }
