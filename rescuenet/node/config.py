from __future__ import annotations

from pathlib import Path
from typing import Literal, Optional

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class NodeConfig(BaseSettings):
    """Configuration for a single independent RescueNet node."""

    model_config = SettingsConfigDict(
        env_prefix="RESCUENET_",
        env_file=".env",
        extra="ignore",
    )

    node_id: str = Field(default="NODE_A", description="Unique node identifier")
    node_name: str = Field(default="RescueNet Node A", description="Human-readable node name")
    role: Literal["RESPONDER", "NODE"] = Field(
        default="RESPONDER",
        description="Authorization role: RESPONDER can update SOS status/priority",
    )

    # Local API / Wi-Fi HTTP bind
    host: str = Field(default="127.0.0.1")
    port: int = Field(default=8001)
    advertise_host: str = Field(default="127.0.0.1")

    # Storage & identity paths
    data_dir: str = Field(default="data")
    db_path: Optional[str] = Field(default=None)
    keys_dir: Optional[str] = Field(default=None)
    trust_registry_path: Optional[str] = Field(default=None)

    # Security
    internal_secret: str = Field(default="rescuenet-dev-secret-2026")
    require_signature: bool = Field(default=True)
    auto_trust_on_first_use: bool = Field(default=True)

    # Wi-Fi Discovery & Seed Peers
    enable_wifi: bool = Field(default=True)
    seed_peers: list[str] = Field(default_factory=list)
    enable_udp_discovery: bool = Field(default=False)
    udp_discovery_port: int = Field(default=9999)
    udp_broadcast_addr: str = Field(default="255.255.255.255")
    udp_discovery_interval_sec: float = Field(default=5.0)

    # BLE Transport
    ble_mode: Literal["off", "sim", "real", "both"] = Field(default="off")
    ble_sim_host: str = Field(default="127.0.0.1")
    ble_sim_port: int = Field(default=0)
    ble_sim_neighbors: list[str] = Field(
        default_factory=list,
        description="Simulated BLE neighbors as 'NODE_ID@HOST:PORT'",
    )
    ble_mtu: int = Field(default=64, ge=20, le=512)
    ble_drop_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    ble_service_uuid: str = Field(default="72657363-7565-6e65-7400-000000000001")
    ble_rx_char_uuid: str = Field(default="72657363-7565-6e65-7400-000000000002")

    # Gossip & Forwarding
    gossip_mode: Literal["flood", "fanout"] = Field(default="fanout")
    gossip_fanout: int = Field(default=3, ge=1)
    default_ttl: int = Field(default=5, ge=1)

    # Store-and-Forward Retry
    retry_interval_sec: float = Field(default=2.0)
    retry_base_backoff_sec: float = Field(default=2.0)
    retry_max_backoff_sec: float = Field(default=60.0)
    message_expiry_sec: float = Field(default=3600.0)

    # Failure Detection & Anti-Entropy
    heartbeat_interval_sec: float = Field(default=5.0)
    suspect_timeout_sec: float = Field(default=15.0)
    unavailable_timeout_sec: float = Field(default=30.0)
    anti_entropy_interval_sec: float = Field(default=10.0)
    sync_batch_size: int = Field(default=50, ge=1)

    @property
    def resolved_db_path(self) -> Path:
        if self.db_path:
            return Path(self.db_path)
        return Path(self.data_dir) / f"{self.node_id}.db"

    @property
    def resolved_keys_dir(self) -> Path:
        if self.keys_dir:
            return Path(self.keys_dir)
        return Path(self.data_dir) / "keys"

    @property
    def resolved_trust_registry_path(self) -> Path:
        if self.trust_registry_path:
            return Path(self.trust_registry_path)
        return Path(self.data_dir) / f"{self.node_id}_trust.json"

    @property
    def base_url(self) -> str:
        return f"http://{self.advertise_host}:{self.port}"

    @property
    def resolved_ble_sim_port(self) -> int:
        return self.ble_sim_port if self.ble_sim_port > 0 else self.port + 1000
