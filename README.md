# RescueNet

**A Hybrid Decentralized Disaster Response System Using Wi-Fi, Bluetooth Low Energy, and Distributed Synchronization**

*Parallel and Distributed Computing (PDC) Semester Project*

---

## Overview

RescueNet is an offline-first, decentralized peer-to-peer (P2P) emergency coordination system designed to operate when internet connectivity and centralized servers fail. Every device runs a complete independent node with its own SQLite database (WAL mode), asynchronous FastAPI/Uvicorn backend, distributed synchronization engine, and local real-time web dashboard.

### Implemented Distributed Computing Concepts
- **Decentralized P2P Architecture:** Zero central coordinator; every node generates, stores, validates, and relays events independently.
- **Event-Based Replication & Idempotency:** Append-only event logs with transactional `NODE_ID:SEQ` identifiers, Ed25519 cryptographic signatures, role-based authorization (`RESPONDER` vs. `NODE`), and `processed_messages` deduplication.
- **Hybrid Communication (`TransportManager`):**
  - **Primary:** Offline local Wi-Fi LAN (HTTP/TCP + UDP broadcast peer discovery).
  - **Fallback:** Bluetooth Low Energy (compact zlib + CRC32 fragmentation/reassembly protocol with both a real `bleak` GATT client adapter and a deterministic Simulated BLE Radio adapter for laptop demos & multi-hop benchmarks).
- **Gossip Dissemination & Application-Level Multi-Hop Relaying:** Configurable controlled flooding or bounded fanout (`k=3`), TTL hop limiting, and sender bounce-back prevention.
- **Persistent Store-and-Forward Delivery:** SQLite-backed `pending_messages` queue with capped exponential backoff and distinct `RELAYED` vs. `RECEIVED` acknowledgements surviving node restarts.
- **Failure Detection & Gap-Aware Anti-Entropy Sync:** Heartbeat monitoring (`ONLINE -> SUSPECTED -> UNAVAILABLE -> RECOVERING`) paired with per-origin contiguous sequence-range sync that repairs arbitrary mid-sequence gaps after network partitions.
- **Causal Ordering & Conflict Resolution:** Lamport logical clocks + Vector Clocks detecting concurrent offline updates and logging entity-specific conflicts (without blindly overwriting SOS/missing-person records or naïvely summing inventory).

---

## Quick Start

### 1. Setup Environment
```powershell
python -m venv .venv
.\.venv\Scripts\pip.exe install -r requirements.txt
```

### 2. Launch a Local 3-Node or 5-Node Hybrid Demo Cluster
```powershell
.\.venv\Scripts\python.exe scripts\launch_demo_cluster.py --nodes 3
```
Open the printed local dashboards side-by-side in your browser:
- `NODE_A (RESPONDER)`: `http://127.0.0.1:8001`
- `NODE_B (RESPONDER)`: `http://127.0.0.1:8002`
- `NODE_C (NODE)`: `http://127.0.0.1:8003`

Use the **Network & Faults** tab on any dashboard to toggle Wi-Fi off (triggering BLE fallback), partition a peer, create concurrent resource edits, and heal the partition to watch anti-entropy convergence and conflict detection live.

### 3. Multi-Laptop Offline Wi-Fi LAN Deployment
Connect laptops to the same local Wi-Fi router (internet disconnected) and start one node per laptop with UDP discovery enabled:
```powershell
# Laptop A (e.g., 192.168.1.101)
.\.venv\Scripts\python.exe -m rescuenet.node.main --node-id NODE_A --host 0.0.0.0 --advertise-host 192.168.1.101 --port 8001 --udp-discovery

# Laptop B (e.g., 192.168.1.102)
.\.venv\Scripts\python.exe -m rescuenet.node.main --node-id NODE_B --host 0.0.0.0 --advertise-host 192.168.1.102 --port 8002 --udp-discovery --peers http://192.168.1.101:8001
```

---

## Automated Tests (All 12 Scenarios)

```powershell
.\.venv\Scripts\pytest.exe -v
```

Covers all 12 testing scenarios from the project specification:
- `tests/test_events.py`: Tests 1, 6, 10 (local SOS & domain creation, Ed25519 verification, duplicate suppression, restart persistence)
- `tests/test_gossip.py`: Tests 2, 3, multi-hop gossip & store-and-forward retry
- `tests/test_sync.py`: Tests 4, 5, 12 + gap-aware range diff unit test
- `tests/test_failures.py`: Tests 9, 11 (Vector-Clock conflict detection & peer failure tolerance)
- `tests/test_transports.py`: Tests 7, 8 (BLE fragmentation/CRC, Wi-Fi -> BLE failover, 3-hop BLE relay & BLE-to-Wi-Fi hybrid bridge)

---

## PDC Performance Evaluation & Charts

Run the full scalability (3, 5, 10, 20 simulated nodes) and transport comparison benchmark suite:
```powershell
.\.venv\Scripts\python.exe -m evaluation.benchmark
.\.venv\Scripts\python.exe -m evaluation.plot_results
```
Outputs CSV/JSON metrics and PNG charts into `evaluation/results/`.
