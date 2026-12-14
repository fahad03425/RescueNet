from __future__ import annotations

import asyncio
import socket
from pathlib import Path
from typing import Any

import pytest
import uvicorn

from rescuenet.node.config import NodeConfig
from rescuenet.node.main import create_app
from rescuenet.node.runtime import NodeRuntime


def get_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def get_free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class LiveNode:
    """Runs a real Uvicorn FastAPI RescueNet node on localhost inside the test event loop."""

    def __init__(self, config: NodeConfig) -> None:
        self.config = config
        self.app = create_app(config)
        self.runtime: NodeRuntime = self.app.state.runtime
        self._server = uvicorn.Server(
            uvicorn.Config(
                self.app,
                host=config.host,
                port=config.port,
                log_level="error",
                access_log=False,
            )
        )
        self._task: asyncio.Task[Any] | None = None

    @property
    def url(self) -> str:
        return self.config.base_url

    async def start(self) -> None:
        self._task = asyncio.create_task(self._server.serve())
        for _ in range(100):
            if self._server.started:
                break
            await asyncio.sleep(0.02)
        if not self._server.started:
            raise RuntimeError(f"LiveNode {self.config.node_id} failed to start on {self.url}")

    async def stop(self) -> None:
        self._server.should_exit = True
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=5.0)
            except asyncio.TimeoutError:
                self._task.cancel()
            self._task = None


async def wait_until(predicate, timeout: float = 6.0, interval: float = 0.05) -> bool:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        res = predicate()
        if asyncio.iscoroutine(res):
            res = await res
        if res:
            return True
        await asyncio.sleep(interval)
    return False


@pytest.fixture
def make_node_config(tmp_path: Path):
    """Factory creating isolated NodeConfig instances with dedicated SQLite DBs."""

    def _factory(node_id: str = "NODE_A", port: int = 0, **overrides: Any) -> NodeConfig:
        chosen_port = port if port > 0 else get_free_port()
        data_dir = tmp_path / node_id
        defaults: dict[str, Any] = {
            "node_id": node_id,
            "node_name": f"RescueNet {node_id}",
            "host": "127.0.0.1",
            "port": chosen_port,
            "advertise_host": "127.0.0.1",
            "data_dir": str(data_dir),
            "enable_udp_discovery": False,
            "udp_discovery_interval_sec": 0.4,
            "ble_mode": "off",
            "heartbeat_interval_sec": 0.3,
            "suspect_timeout_sec": 0.9,
            "unavailable_timeout_sec": 1.6,
            "anti_entropy_interval_sec": 0.6,
            "retry_interval_sec": 0.25,
            "retry_base_backoff_sec": 0.2,
            "retry_max_backoff_sec": 1.0,
        }
        defaults.update(overrides)
        return NodeConfig(**defaults)

    return _factory


@pytest.fixture
def make_app(make_node_config):
    def _factory(node_id: str = "NODE_A", port: int = 0, **overrides: Any):
        cfg = make_node_config(node_id=node_id, port=port, **overrides)
        return create_app(cfg)

    return _factory
