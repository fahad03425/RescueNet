from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def generate_plots(results_dir: Path = Path("evaluation/results")) -> list[Path]:
    json_path = results_dir / "benchmark_results.json"
    if not json_path.exists():
        raise FileNotFoundError(f"Run evaluation/benchmark.py first ({json_path} not found).")

    data = json.loads(json_path.read_text(encoding="utf-8"))
    scal = data["scalability"]
    trans = data["transports"]
    saved: list[Path] = []

    nodes = [r["node_count"] for r in scal]

    # 1. Scalability: Latency & Convergence/Recovery Time
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))
    ax1.plot(nodes, [r["mean_latency_ms"] for r in scal], marker="o", label="Mean Latency (ms)")
    ax1.plot(nodes, [r["p95_latency_ms"] for r in scal], marker="s", linestyle="--", label="P95 Latency (ms)")
    ax1.set_title("Delivery Latency vs. Node Count (Simulated)")
    ax1.set_xlabel("Number of Nodes")
    ax1.set_ylabel("Latency (ms)")
    ax1.set_xticks(nodes)
    ax1.grid(True, alpha=0.3)
    ax1.legend()

    ax2.plot(nodes, [r["convergence_time_sec"] for r in scal], marker="o", label="Gossip Convergence (s)")
    ax2.plot(nodes, [r["recovery_time_sec"] for r in scal], marker="^", label="Disconnect Recovery (s)")
    ax2.set_title("Convergence & Recovery Time vs. Node Count")
    ax2.set_xlabel("Number of Nodes")
    ax2.set_ylabel("Time (seconds)")
    ax2.set_xticks(nodes)
    ax2.grid(True, alpha=0.3)
    ax2.legend()

    plt.tight_layout()
    p1 = results_dir / "scalability_latency_convergence.png"
    plt.savefig(p1, dpi=150)
    plt.close(fig)
    saved.append(p1)

    # 2. Scalability: Network Overhead & Duplicate Rate
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))
    ax1.bar([str(n) for n in nodes], [r["network_messages_per_event"] for r in scal], color="#3b82f6")
    ax1.set_title("Network Overhead (Messages / Unique Event)")
    ax1.set_xlabel("Number of Nodes")
    ax1.set_ylabel("Messages per Event")
    ax1.grid(True, axis="y", alpha=0.3)

    ax2.bar([str(n) for n in nodes], [r["duplicate_rate_pct"] for r in scal], color="#f59e0b")
    ax2.set_title("Duplicate Message Rate (%)")
    ax2.set_xlabel("Number of Nodes")
    ax2.set_ylabel("Duplicate Rate (%)")
    ax2.grid(True, axis="y", alpha=0.3)

    plt.tight_layout()
    p2 = results_dir / "scalability_overhead_duplicates.png"
    plt.savefig(p2, dpi=150)
    plt.close(fig)
    saved.append(p2)

    # 3. Transport Comparison: Wi-Fi vs BLE Multi-Hop vs Hybrid Bridge
    labels = [t["transport_mode"].replace("_", "\n").upper() for t in trans]
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.5))
    ax1.bar(labels, [t["end_to_end_latency_ms"] for t in trans], color=["#22c55e", "#a855f7", "#38bdf8"])
    ax1.set_title("3-Hop End-to-End Latency by Transport")
    ax1.set_ylabel("Mean Latency (ms)")
    ax1.grid(True, axis="y", alpha=0.3)

    ax2.bar(labels, [t["total_bytes_per_event"] for t in trans], color=["#22c55e", "#a855f7", "#38bdf8"])
    ax2.set_title("Wire Bytes per Unique Event by Transport")
    ax2.set_ylabel("Bytes / Event")
    ax2.grid(True, axis="y", alpha=0.3)

    plt.tight_layout()
    p3 = results_dir / "transport_comparison.png"
    plt.savefig(p3, dpi=150)
    plt.close(fig)
    saved.append(p3)

    print("Generated charts:", [str(p) for p in saved])
    return saved


if __name__ == "__main__":
    generate_plots()
