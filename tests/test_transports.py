from __future__ import annotations

import random

import pytest

from rescuenet.application.schemas import SOSCreateRequest
from rescuenet.networking.ble_protocol import (
    BLEFrameReassembler,
    PKT_EVENT,
    fragment_packet,
)
from tests.conftest import LiveNode, get_free_port, get_free_udp_port, wait_until


def test_ble_fragmentation_out_of_order_and_crc_check():
    """Verify BLE compact framing, small MTU splitting, CRC corruption detection, and out-of-order reassembly."""
    payload = {
        "sender_node": "NODE_A",
        "event": {
            "event_id": "NODE_A:000042",
            "description": "Emergency medical evacuation needed for 12 civilians near River Bridge",
            "priority": "CRITICAL",
            "vector_clock": {"NODE_A": 42, "NODE_B": 17},
        },
    }
    frames = fragment_packet(PKT_EVENT, payload, mtu=32)
    assert len(frames) >= 4
    assert all(len(f) <= 32 for f in frames)

    reassembler = BLEFrameReassembler(timeout_sec=10.0)

    # Corrupt one frame's byte -> CRC32 must reject it cleanly
    bad_frame = bytearray(frames[0])
    bad_frame[-6] ^= 0xFF
    assert reassembler.feed_frame("ble:peer1", bytes(bad_frame)) is None

    # Deliver all valid frames in shuffled order -> exact reassembly
    shuffled = list(frames)
    random.Random(7).shuffle(shuffled)
    result = None
    for f in shuffled:
        res = reassembler.feed_frame("ble:peer1", f)
        if res is not None:
            result = res

    assert result is not None
    pkt_type, decoded, total_bytes = result
    assert pkt_type == PKT_EVENT
    assert decoded == payload
    assert total_bytes > 0


@pytest.mark.asyncio
async def test_7_wifi_disabled_falls_back_to_ble(make_node_config):
    """Test 7: Disconnect Wi-Fi and verify TransportManager seamlessly falls back to BLE."""
    p_a, p_b = get_free_port(), get_free_port()
    ble_a, ble_b = get_free_udp_port(), get_free_udp_port()

    node_a = LiveNode(
        make_node_config(
            "NODE_A",
            port=p_a,
            seed_peers=[f"http://127.0.0.1:{p_b}"],
            ble_mode="sim",
            ble_sim_port=ble_a,
            ble_sim_neighbors=[f"NODE_B@127.0.0.1:{ble_b}"],
            ble_mtu=48,
        )
    )
    node_b = LiveNode(
        make_node_config(
            "NODE_B",
            port=p_b,
            seed_peers=[f"http://127.0.0.1:{p_a}"],
            ble_mode="sim",
            ble_sim_port=ble_b,
            ble_sim_neighbors=[f"NODE_A@127.0.0.1:{ble_a}"],
            ble_mtu=48,
        )
    )

    await node_a.start()
    await node_b.start()
    try:
        # Disable Wi-Fi on both nodes to force BLE transport failover
        node_a.runtime.fault_injector.wifi_disabled = True
        node_b.runtime.fault_injector.wifi_disabled = True

        sos = await node_a.runtime.sos_service.create_sos(
            SOSCreateRequest(
                description="Wi-Fi down — SOS transmitted via BLE fallback",
                latitude=33.68,
                longitude=73.04,
                people_affected=3,
                priority="CRITICAL",
            )
        )

        assert await wait_until(
            lambda: node_b.runtime.event_repo.get_sos(sos["sos_id"]), timeout=4.0
        )
        assert node_a.runtime.metrics.messages_sent_ble >= 1
        assert node_b.runtime.metrics.messages_received_ble >= 1
        assert node_a.runtime.metrics.messages_sent_wifi == 0
    finally:
        await node_a.stop()
        await node_b.stop()


@pytest.mark.asyncio
async def test_8_multi_hop_ble_relay_and_hybrid_bridge(make_node_config):
    """Test 8: Relay an SOS across 3 hops (A --BLE--> B --BLE--> C) and hybrid (A --BLE--> B --WiFi--> D)."""
    p_a, p_b, p_c, p_d = (get_free_port() for _ in range(4))
    ble_a, ble_b, ble_c = (get_free_udp_port() for _ in range(3))

    # A: BLE-only (can only reach B via BLE)
    node_a = LiveNode(
        make_node_config(
            "NODE_A",
            port=p_a,
            enable_wifi=False,
            ble_mode="sim",
            ble_sim_port=ble_a,
            ble_sim_neighbors=[f"NODE_B@127.0.0.1:{ble_b}"],
            ble_mtu=48,
        )
    )
    # B: Hybrid relay (BLE neighbors A & C + Wi-Fi peer D)
    node_b = LiveNode(
        make_node_config(
            "NODE_B",
            port=p_b,
            enable_wifi=True,
            seed_peers=[f"http://127.0.0.1:{p_d}"],
            ble_mode="sim",
            ble_sim_port=ble_b,
            ble_sim_neighbors=[
                f"NODE_A@127.0.0.1:{ble_a}",
                f"NODE_C@127.0.0.1:{ble_c}",
            ],
            ble_mtu=48,
        )
    )
    # C: BLE-only (can only reach B via BLE, NOT A)
    node_c = LiveNode(
        make_node_config(
            "NODE_C",
            port=p_c,
            enable_wifi=False,
            ble_mode="sim",
            ble_sim_port=ble_c,
            ble_sim_neighbors=[f"NODE_B@127.0.0.1:{ble_b}"],
            ble_mtu=48,
        )
    )
    # D: Wi-Fi-only (reaches B via Wi-Fi, no BLE radio)
    node_d = LiveNode(
        make_node_config(
            "NODE_D",
            port=p_d,
            enable_wifi=True,
            seed_peers=[f"http://127.0.0.1:{p_b}"],
            ble_mode="off",
        )
    )

    for n in (node_a, node_b, node_c, node_d):
        await n.start()
    try:
        # Wait for B <-> D Wi-Fi handshake
        assert await wait_until(
            lambda: node_b.runtime.peer_manager.get_peer("NODE_D"), timeout=4.0
        )

        # Create SOS on BLE-only Node A
        sos = await node_a.runtime.sos_service.create_sos(
            SOSCreateRequest(
                description="Multi-hop BLE relay + Wi-Fi bridge SOS",
                latitude=33.75,
                longitude=73.12,
                people_affected=5,
                priority="CRITICAL",
            )
        )

        # Must reach B (BLE hop 1), C (BLE hop 2), AND D (Hybrid BLE -> Wi-Fi bridge)!
        assert await wait_until(
            lambda: node_b.runtime.event_repo.get_sos(sos["sos_id"]), timeout=4.0
        )
        assert await wait_until(
            lambda: node_c.runtime.event_repo.get_sos(sos["sos_id"]), timeout=4.0
        )
        assert await wait_until(
            lambda: node_d.runtime.event_repo.get_sos(sos["sos_id"]), timeout=4.0
        )

        # Verify zero duplicate projections on every node
        for n in (node_a, node_b, node_c, node_d):
            assert len(await n.runtime.event_repo.list_sos()) == 1

        # Verify TTL was decremented by relay B (origin=5 -> B stores 5 -> C & D receive 4)
        ev_c = (await node_c.runtime.event_repo.list_events())[0]
        ev_d = (await node_d.runtime.event_repo.list_events())[0]
        assert ev_c["ttl"] == 4
        assert ev_d["ttl"] == 4
    finally:
        for n in (node_a, node_b, node_c, node_d):
            await n.stop()
