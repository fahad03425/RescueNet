from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime, timezone


@dataclass
class NodeMetrics:
    """In-memory PDC telemetry collector per node for experimental evaluation (Section 25)."""

    node_id: str
    started_at: float = field(default_factory=time.time)

    # Event counters
    events_created_local: int = 0
    events_received_unique: int = 0
    events_received_duplicate: int = 0
    events_rejected_invalid: int = 0
    conflicts_detected: int = 0

    # Network & transport counters
    messages_sent_wifi: int = 0
    messages_sent_ble: int = 0
    bytes_sent_wifi: int = 0
    bytes_sent_ble: int = 0
    messages_received_wifi: int = 0
    messages_received_ble: int = 0
    bytes_received_wifi: int = 0
    bytes_received_ble: int = 0

    # Sync & queue counters
    sync_rounds_completed: int = 0
    sync_events_pulled: int = 0
    acks_sent: int = 0
    acks_received: int = 0
    retries_attempted: int = 0

    # Latency tracking (ms) for remote events
    delivery_latencies_ms: list[float] = field(default_factory=list)

    def record_remote_delivery_latency(self, created_at_iso: str) -> None:
        try:
            created = datetime.fromisoformat(created_at_iso.replace("Z", "+00:00"))
            now = datetime.now(timezone.utc)
            latency_ms = max(0.0, (now - created).total_seconds() * 1000.0)
            self.delivery_latencies_ms.append(latency_ms)
            if len(self.delivery_latencies_ms) > 5000:
                self.delivery_latencies_ms = self.delivery_latencies_ms[-5000:]
        except ValueError:
            pass

    def record_send(self, transport: str, num_bytes: int) -> None:
        if transport == "ble":
            self.messages_sent_ble += 1
            self.bytes_sent_ble += num_bytes
        else:
            self.messages_sent_wifi += 1
            self.bytes_sent_wifi += num_bytes

    def record_receive(self, transport: str, num_bytes: int) -> None:
        if transport == "ble":
            self.messages_received_ble += 1
            self.bytes_received_ble += num_bytes
        else:
            self.messages_received_wifi += 1
            self.bytes_received_wifi += num_bytes

    @property
    def duplicate_rate(self) -> float:
        total = self.events_received_unique + self.events_received_duplicate
        return (self.events_received_duplicate / total) if total > 0 else 0.0

    def snapshot(self) -> dict:
        latencies = sorted(self.delivery_latencies_ms)
        avg_lat = (sum(latencies) / len(latencies)) if latencies else 0.0
        p50_lat = latencies[len(latencies) // 2] if latencies else 0.0
        p95_lat = latencies[int(len(latencies) * 0.95)] if latencies else 0.0
        uptime = max(0.001, time.time() - self.started_at)
        total_processed = self.events_created_local + self.events_received_unique
        return {
            "node_id": self.node_id,
            "uptime_sec": round(uptime, 2),
            "events_created_local": self.events_created_local,
            "events_received_unique": self.events_received_unique,
            "events_received_duplicate": self.events_received_duplicate,
            "events_rejected_invalid": self.events_rejected_invalid,
            "conflicts_detected": self.conflicts_detected,
            "duplicate_rate": round(self.duplicate_rate, 4),
            "throughput_events_per_sec": round(total_processed / uptime, 3),
            "latency_ms": {
                "count": len(latencies),
                "mean": round(avg_lat, 2),
                "p50": round(p50_lat, 2),
                "p95": round(p95_lat, 2),
            },
            "network": {
                "messages_sent_wifi": self.messages_sent_wifi,
                "messages_sent_ble": self.messages_sent_ble,
                "bytes_sent_wifi": self.bytes_sent_wifi,
                "bytes_sent_ble": self.bytes_sent_ble,
                "messages_received_wifi": self.messages_received_wifi,
                "messages_received_ble": self.messages_received_ble,
                "bytes_received_wifi": self.bytes_received_wifi,
                "bytes_received_ble": self.bytes_received_ble,
            },
            "sync_rounds_completed": self.sync_rounds_completed,
            "sync_events_pulled": self.sync_events_pulled,
            "acks_sent": self.acks_sent,
            "acks_received": self.acks_received,
            "retries_attempted": self.retries_attempted,
        }
