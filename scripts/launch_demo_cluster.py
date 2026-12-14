from __future__ import annotations

import argparse
import subprocess
import sys
import time
from pathlib import Path


def launch_cluster(num_nodes: int = 3, base_port: int = 8001, data_dir: str = "data/demo") -> None:
    """Launch N independent RescueNet node processes with hybrid Wi-Fi + Simulated BLE."""
    python_exe = sys.executable
    root = Path(__file__).resolve().parent.parent
    procs: list[subprocess.Popen] = []

    node_ids = [f"NODE_{chr(65 + i)}" for i in range(num_nodes)]
    ports = [base_port + i for i in range(num_nodes)]
    ble_ports = [base_port + 1000 + i for i in range(num_nodes)]

    print(f"Launching {num_nodes} independent RescueNet nodes (Wi-Fi + Simulated BLE)...")
    print("-" * 72)

    try:
        for i in range(num_nodes):
            # Ring Wi-Fi seed peers + adjacent BLE radio neighbors
            prev_i = (i - 1) % num_nodes
            next_i = (i + 1) % num_nodes
            wifi_seeds = sorted(
                {f"http://127.0.0.1:{ports[prev_i]}", f"http://127.0.0.1:{ports[next_i]}"}
                - {f"http://127.0.0.1:{ports[i]}"}
            )
            ble_neighbors = sorted(
                {
                    f"{node_ids[prev_i]}@127.0.0.1:{ble_ports[prev_i]}",
                    f"{node_ids[next_i]}@127.0.0.1:{ble_ports[next_i]}",
                }
                - {f"{node_ids[i]}@127.0.0.1:{ble_ports[i]}"}
            )
            role = "RESPONDER" if i < 2 else "NODE"

            cmd = [
                python_exe,
                "-m",
                "rescuenet.node.main",
                "--node-id",
                node_ids[i],
                "--role",
                role,
                "--host",
                "127.0.0.1",
                "--port",
                str(ports[i]),
                "--data-dir",
                f"{data_dir}/{node_ids[i]}",
                "--ble-mode",
                "sim",
                "--ble-sim-port",
                str(ble_ports[i]),
                "--ble-mtu",
                "64",
                "--peers",
                *wifi_seeds,
                "--ble-neighbors",
                *ble_neighbors,
            ]
            proc = subprocess.Popen(cmd, cwd=str(root))
            procs.append(proc)
            print(
                f"  {node_ids[i]} ({role:9s}) -> Dashboard: http://127.0.0.1:{ports[i]}  "
                f"[BLE sim :{ble_ports[i]}]"
            )

        print("-" * 72)
        print("All nodes running. Open any dashboard URL above in your browser.")
        print("Press Ctrl+C to stop all nodes cleanly.")

        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\nShutting down RescueNet cluster...")
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        print("Cluster stopped.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Launch a local multi-node RescueNet demo cluster.")
    parser.add_argument("--nodes", type=int, default=3, choices=[3, 4, 5])
    parser.add_argument("--base-port", type=int, default=8001)
    parser.add_argument("--data-dir", default="data/demo")
    args = parser.parse_args()
    launch_cluster(num_nodes=args.nodes, base_port=args.base_port, data_dir=args.data_dir)
