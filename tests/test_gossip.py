from __future__ import annotations

import asyncio

import httpx
import pytest

from tests.conftest import LiveNode, get_free_port, wait_until


@pytest.mark.asyncio
async def test_2_and_3_wifi_lan_peer_replication_offline(make_node_config):
    """Tests 2 & 3: Connect A, B, C over local Wi-Fi (no internet) and propagate SOS via gossip."""
    p_a, p_b, p_c = get_free_port(), get_free_port(), get_free_port()

    node_a = LiveNode(make_node_config("NODE_A", port=p_a, seed_peers=[f"http://127.0.0.1:{p_b}"]))
    node_b = LiveNode(
        make_node_config(
            "NODE_B",
            port=p_b,
            seed_peers=[f"http://127.0.0.1:{p_a}", f"http://127.0.0.1:{p_c}"],
        )
    )
    node_c = LiveNode(make_node_config("NODE_C", port=p_c, seed_peers=[f"http://127.0.0.1:{p_b}"]))

    await node_a.start()
    await node_b.start()
    await node_c.start()
    try:
        # Wait for A <-> B <-> C peer discovery handshakes
        assert await wait_until(
            lambda: node_a.runtime.peer_manager.get_peer("NODE_B"), timeout=4.0
        )
        assert await wait_until(
            lambda: node_b.runtime.peer_manager.get_peer("NODE_C"), timeout=4.0
        )

        # Create SOS on Node A — note A has NO direct link to C, so B must relay via multi-hop gossip!
        async with httpx.AsyncClient() as client:
            resp = await client.post(
                f"{node_a.url}/api/sos",
                json={
                    "description": "Landslide blocking road",
                    "latitude": 33.72,
                    "longitude": 73.06,
                    "people_affected": 6,
                    "medical_required": True,
                    "priority": "CRITICAL",
                },
            )
            assert resp.status_code == 201
            sos_id = resp.json()["sos_id"]

        # Verify event reaches B directly and C via multi-hop gossip relay through B
        assert await wait_until(
            lambda: node_b.runtime.event_repo.get_sos(sos_id), timeout=4.0
        )
        assert await wait_until(
            lambda: node_c.runtime.event_repo.get_sos(sos_id), timeout=4.0
        )

        # Verify TTL decremented properly on multi-hop relay
        ev_b = (await node_b.runtime.event_repo.list_events())[0]
        ev_c = (await node_c.runtime.event_repo.list_events())[0]
        assert ev_b["ttl"] == 5
        assert ev_c["ttl"] == 4

        # Verify ACK was received back at Node A
        assert await wait_until(
            lambda: _has_ack(node_a, "NODE_A:000001"), timeout=3.0
        )
    finally:
        await node_a.stop()
        await node_b.stop()
        await node_c.stop()


async def _has_ack(node: LiveNode, event_id: str) -> bool:
    acks = await node.runtime.event_repo.list_acknowledgements(event_id=event_id)
    return len(acks) > 0


@pytest.mark.asyncio
async def test_store_and_forward_retry_when_peer_starts_later(make_node_config):
    """Store-and-Forward: Event created while offline persists in queue and delivers when peer joins."""
    p_a, p_b = get_free_port(), get_free_port()
    node_a = LiveNode(make_node_config("NODE_A", port=p_a, seed_peers=[f"http://127.0.0.1:{p_b}"]))
    node_b = LiveNode(make_node_config("NODE_B", port=p_b, seed_peers=[f"http://127.0.0.1:{p_a}"]))

    await node_a.start()
    try:
        # Node B is NOT running yet — Node A creates an SOS offline
        sos = await node_a.runtime.sos_service.create_sos(
            __import__("rescuenet.application.schemas", fromlist=["SOSCreateRequest"]).SOSCreateRequest(
                description="Offline SOS queued for delivery",
                latitude=33.6,
                longitude=73.0,
                people_affected=3,
            )
        )
        assert await node_a.runtime.message_queue.count_active() >= 1

        # Now Node B comes online; discovery + store-and-forward retry delivers the queued SOS
        await node_b.start()
        assert await wait_until(
            lambda: node_b.runtime.event_repo.get_sos(sos["sos_id"]), timeout=5.0
        )
    finally:
        await node_b.stop()
        await node_a.stop()
