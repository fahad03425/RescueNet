from __future__ import annotations

import asyncio
import csv
import json
import shutil
import socket
import tempfile
import time
from pathlib import Path
from typing import Any

import uvicorn

from rescuenet.application.schemas import SOSCreateRequest
from rescuenet.node.config import NodeConfig
from rescuenet.node.main import create_app


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _free_udp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class BenchmarkNode:
    def __init__(self, config: NodeConfig) -> None:
        self.config = config
        self.app = create_app(config)
        self.runtime = self.app.state.runtime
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

    async def start(self) -> None:
        self._task = asyncio.create_task(self._server.serve())
        for _ in range(150):
            if self._server.started:
                break
            await asyncio.sleep(0.02)
        if not self._server.started:
            raise RuntimeError(f"Failed to start benchmark node {self.config.node_id}")

    async def stop(self) -> None:
        self._server.should_exit = True
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=5.0)
            except asyncio.TimeoutError:
                self._task.cancel()
            self._task = None


async def _wait_converged(nodes: list[BenchmarkNode], expected_events: int, timeout: float = 20.0) -> tuple[bool, float]:
    start = time.perf_counter()
    while (time.perf_counter() - start) < timeout:
        counts = [await n.runtime.event_repo.get_event_count() for n in nodes]
        if all(c >= expected_events for c in counts):
            return True, time.perf_counter() - start
        await asyncio.sleep(0.05)
    return False, time.perf_counter() - start


async def run_scalability_experiment(node_count: int, events_to_generate: int = 10) -> dict[str, Any]:
    """Evaluate 3, 5, 10, or 20 simulated local RescueNet nodes on all PDC metrics (Section 25)."""
    tmp_dir = Path(tempfile.mkdtemp(prefix=f"rescuenet_bench_{node_count}_"))
    ports = [_free_tcp_port() for _ in range(node_count)]
    urls = [f"http://127.0.0.1:{p}" for p in ports]

    nodes: list[BenchmarkNode] = []
    for i in range(node_count):
        # Ring + chord seed topology so gossip fanout (k=3) scales cleanly up to 20 nodes
        neighbor_indices = {
            (i - 1) % node_count,
            (i + 1) % node_count,
            (i + max(2, node_count // 3)) % node_count,
        }
        neighbor_indices.discard(i)
        seeds = [urls[j] for j in sorted(neighbor_indices)]
        cfg = NodeConfig(
            node_id=f"SIM_{i + 1:02d}",
            node_name=f"Simulated Node {i + 1}",
            host="127.0.0.1",
            port=ports[i],
            advertise_host="127.0.0.1",
            data_dir=str(tmp_dir / f"SIM_{i + 1:02d}"),
            seed_peers=seeds,
            enable_udp_discovery=False,
            udp_discovery_interval_sec=0.4,
            ble_mode="off",
            gossip_mode="fanout",
            gossip_fanout=3,
            default_ttl=max(5, node_count // 2 + 2),
            heartbeat_interval_sec=0.5,
            suspect_timeout_sec=1.5,
            unavailable_timeout_sec=3.0,
            anti_entropy_interval_sec=0.8,
            retry_interval_sec=0.3,
        )
        nodes.append(BenchmarkNode(cfg))

    try:
        await asyncio.gather(*(n.start() for n in nodes))
        # Wait for initial peer handshakes
        t_boot = time.perf_counter()
        while (time.perf_counter() - t_boot) < 8.0:
            min_peers = min([len(await n.runtime.peer_manager.get_all_peers()) for n in nodes])
            if min_peers >= min(2, node_count - 1):
                break
            await asyncio.sleep(0.08)

        # 1. Steady-state gossip throughput & latency
        t0 = time.perf_counter()
        for e in range(events_to_generate):
            origin = nodes[e % node_count]
            await origin.runtime.sos_service.create_sos(
                SOSCreateRequest(
                    description=f"Benchmark SOS #{e + 1}",
                    latitude=33.68 + 0.001 * e,
                    longitude=73.04 + 0.001 * e,
                    people_affected=(e % 5) + 1,
                    priority="CRITICAL",
                )
            )

        converged, conv_time = await _wait_converged(nodes, events_to_generate, timeout=18.0)
        elapsed_gen = max(0.001, time.perf_counter() - t0)

        # Compute delivery success rate across all node-event pairs
        total_expected_copies = node_count * events_to_generate
        total_actual_copies = sum([await n.runtime.event_repo.get_event_count() for n in nodes])
        delivery_success_pct = round((total_actual_copies / total_expected_copies) * 100.0, 2)

        # 2. Disconnect/Reconnect recovery time (disconnect last node, emit 3 events, reconnect)
        victim = nodes[-1]
        victim.runtime.fault_injector.wifi_disabled = True
        await asyncio.sleep(0.3)
        for k in range(3):
            await nodes[0].runtime.sos_service.create_sos(
                SOSCreateRequest(
                    description=f"During-disconnect SOS #{k + 1}",
                    latitude=33.7,
                    longitude=73.1,
                    people_affected=2,
                )
            )
        await asyncio.sleep(0.4)
        victim.runtime.fault_injector.wifi_disabled = False
        rec_ok, recovery_time = await _wait_converged(
            nodes, events_to_generate + 3, timeout=15.0
        )

        # Aggregate metrics
        latencies: list[float] = []
        total_msgs = 0
        total_bytes = 0
        total_unique_rx = 0
        total_dup_rx = 0
        for n in nodes:
            m = n.runtime.metrics
            latencies.extend(m.delivery_latencies_ms)
            total_msgs += m.messages_sent_wifi + m.messages_sent_ble
            total_bytes += m.bytes_sent_wifi + m.bytes_sent_ble
            total_unique_rx += m.events_received_unique
            total_dup_rx += m.events_received_duplicate

        latencies.sort()
        mean_lat = sum(latencies) / len(latencies) if latencies else 0.0
        p50_lat = latencies[len(latencies) // 2] if latencies else 0.0
        p95_lat = latencies[int(len(latencies) * 0.95)] if latencies else 0.0
        dup_rate_pct = (
            (total_dup_rx / (total_unique_rx + total_dup_rx)) * 100.0
            if (total_unique_rx + total_dup_rx) > 0
            else 0.0
        )
        total_unique_events = events_to_generate + 3

        return {
            "node_type": "simulated_local",
            "node_count": node_count,
            "events_generated": total_unique_events,
            "converged": converged and rec_ok,
            "delivery_success_rate_pct": delivery_success_pct,
            "mean_latency_ms": round(mean_lat, 2),
            "p50_latency_ms": round(p50_lat, 2),
            "p95_latency_ms": round(p95_lat, 2),
            "throughput_events_per_sec": round(events_to_generate / elapsed_gen, 2),
            "convergence_time_sec": round(conv_time, 3),
            "recovery_time_sec": round(recovery_time, 3),
            "duplicate_rate_pct": round(dup_rate_pct, 2),
            "network_messages_per_event": round(total_msgs / total_unique_events, 2),
            "network_bytes_per_event": round(total_bytes / total_unique_events, 1),
        }
    finally:
        await asyncio.gather(*(n.stop() for n in nodes), return_exceptions=True)
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def run_transport_comparison(events_to_generate: int = 8) -> list[dict[str, Any]]:
    """Compare Wi-Fi LAN vs. BLE Multi-Hop (MTU=64B) vs. Hybrid BLE+Wi-Fi on a 3-node chain."""
    results: list[dict[str, Any]] = []

    for mode in ("wifi_only", "ble_multihop", "hybrid_bridge"):
        tmp_dir = Path(tempfile.mkdtemp(prefix=f"rescuenet_tx_{mode}_"))
        p_a, p_b, p_c = _free_tcp_port(), _free_tcp_port(), _free_tcp_port()
        ble_a, ble_b, ble_c = _free_udp_port(), _free_udp_port(), _free_udp_port()

        if mode == "wifi_only":
            cfgs = [
                NodeConfig(
                    node_id="TX_A", port=p_a, data_dir=str(tmp_dir / "A"),
                    seed_peers=[f"http://127.0.0.1:{p_b}"], ble_mode="off",
                    udp_discovery_interval_sec=0.3, anti_entropy_interval_sec=1.0,
                ),
                NodeConfig(
                    node_id="TX_B", port=p_b, data_dir=str(tmp_dir / "B"),
                    seed_peers=[f"http://127.0.0.1:{p_a}", f"http://127.0.0.1:{p_c}"], ble_mode="off",
                    udp_discovery_interval_sec=0.3, anti_entropy_interval_sec=1.0,
                ),
                NodeConfig(
                    node_id="TX_C", port=p_c, data_dir=str(tmp_dir / "C"),
                    seed_peers=[f"http://127.0.0.1:{p_b}"], ble_mode="off",
                    udp_discovery_interval_sec=0.3, anti_entropy_interval_sec=1.0,
                ),
            ]
        elif mode == "ble_multihop":
            cfgs = [
                NodeConfig(
                    node_id="TX_A", port=p_a, data_dir=str(tmp_dir / "A"),
                    enable_wifi=False, ble_mode="sim", ble_sim_port=ble_a,
                    ble_sim_neighbors=[f"TX_B@127.0.0.1:{ble_b}"], ble_mtu=64,
                ),
                NodeConfig(
                    node_id="TX_B", port=p_b, data_dir=str(tmp_dir / "B"),
                    enable_wifi=False, ble_mode="sim", ble_sim_port=ble_b,
                    ble_sim_neighbors=[f"TX_A@127.0.0.1:{ble_a}", f"TX_C@127.0.0.1:{ble_c}"], ble_mtu=64,
                ),
                NodeConfig(
                    node_id="TX_C", port=p_c, data_dir=str(tmp_dir / "C"),
                    enable_wifi=False, ble_mode="sim", ble_sim_port=ble_c,
                    ble_sim_neighbors=[f"TX_B@127.0.0.1:{ble_b}"], ble_mtu=64,
                ),
            ]
        else:  # hybrid_bridge: A --BLE--> B --Wi-Fi--> C
            cfgs = [
                NodeConfig(
                    node_id="TX_A", port=p_a, data_dir=str(tmp_dir / "A"),
                    enable_wifi=False, ble_mode="sim", ble_sim_port=ble_a,
                    ble_sim_neighbors=[f"TX_B@127.0.0.1:{ble_b}"], ble_mtu=64,
                ),
                NodeConfig(
                    node_id="TX_B", port=p_b, data_dir=str(tmp_dir / "B"),
                    enable_wifi=True, seed_peers=[f"http://127.0.0.1:{p_c}"],
                    ble_mode="sim", ble_sim_port=ble_b,
                    ble_sim_neighbors=[f"TX_A@127.0.0.1:{ble_a}"], ble_mtu=64,
                    udp_discovery_interval_sec=0.3,
                ),
                NodeConfig(
                    node_id="TX_C", port=p_c, data_dir=str(tmp_dir / "C"),
                    enable_wifi=True, seed_peers=[f"http://127.0.0.1:{p_b}"], ble_mode="off",
                    udp_discovery_interval_sec=0.3,
                ),
            ]

        nodes = [BenchmarkNode(c) for c in cfgs]
        try:
            await asyncio.gather(*(n.start() for n in nodes))
            await asyncio.sleep(0.8)

            t0 = time.perf_counter()
            for i in range(events_to_generate):
                await nodes[0].runtime.sos_service.create_sos(
                    SOSCreateRequest(
                        description=f"{mode} SOS #{i + 1}",
                        latitude=33.68,
                        longitude=73.04,
                        people_affected=2,
                    )
                )
                await asyncio.sleep(0.03)

            ok, conv_sec = await _wait_converged(nodes, events_to_generate, timeout=10.0)
            elapsed = max(0.001, time.perf_counter() - t0)

            lat_c = nodes[2].runtime.metrics.delivery_latencies_ms
            mean_lat_c = sum(lat_c) / len(lat_c) if lat_c else 0.0
            total_bytes = sum(
                n.runtime.metrics.bytes_sent_wifi + n.runtime.metrics.bytes_sent_ble
                for n in nodes
            )
            results.append(
                {
                    "transport_mode": mode,
                    "events_generated": events_to_generate,
                    "converged": ok,
                    "end_to_end_latency_ms": round(mean_lat_c, 2),
                    "convergence_time_sec": round(conv_sec, 3),
                    "throughput_events_per_sec": round(events_to_generate / elapsed, 2),
                    "total_bytes_per_event": round(total_bytes / events_to_generate, 1),
                }
            )
        finally:
            await asyncio.gather(*(n.stop() for n in nodes), return_exceptions=True)
            shutil.rmtree(tmp_dir, ignore_errors=True)

    return results


async def run_all_benchmarks(output_dir: Path) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    scalability_results = []
    for n in (3, 5, 10, 20):
        print(f"[Benchmark] Running {n}-node simulated scalability experiment...")
        res = await run_scalability_experiment(node_count=n, events_to_generate=10)
        scalability_results.append(res)
        print(
            f"  -> {n} nodes: success={res['delivery_success_rate_pct']}% "
            f"latency={res['mean_latency_ms']}ms conv={res['convergence_time_sec']}s "
            f"recovery={res['recovery_time_sec']}s dup={res['duplicate_rate_pct']}%"
        )

    print("[Benchmark] Running Wi-Fi vs BLE vs Hybrid transport comparison...")
    transport_results = await run_transport_comparison(events_to_generate=8)
    for t in transport_results:
        print(
            f"  -> {t['transport_mode']}: e2e_latency={t['end_to_end_latency_ms']}ms "
            f"bytes/ev={t['total_bytes_per_event']} converged={t['converged']}"
        )

    full = {
        "scalability": scalability_results,
        "transports": transport_results,
    }
    (output_dir / "benchmark_results.json").write_text(
        json.dumps(full, indent=2), encoding="utf-8"
    )

    # Export CSV tables for easy inclusion in semester report
    with (output_dir / "scalability.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(scalability_results[0].keys()))
        writer.writeheader()
        writer.writerows(scalability_results)

    with (output_dir / "transports.csv").open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(transport_results[0].keys()))
        writer.writeheader()
        writer.writerows(transport_results)

    print(f"[Benchmark] Saved results to {output_dir}")
    return full


if __name__ == "__main__":
    asyncio.run(run_all_benchmarks(Path("evaluation/results")))
