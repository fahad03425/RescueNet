from __future__ import annotations

import pytest

from rescuenet.application.schemas import (
    MissingPersonCreateRequest,
    MissingPersonUpdateRequest,
    ResourceCreateRequest,
    ResourceUpdateRequest,
    SOSCreateRequest,
)
from tests.conftest import LiveNode, get_free_port, wait_until


@pytest.mark.asyncio
async def test_9_concurrent_updates_detected_by_vector_clocks(make_node_config):
    """Test 9: Partitioned nodes concurrently update the same resource & missing person -> conflicts flagged."""
    p_a, p_b = get_free_port(), get_free_port()
    node_a = LiveNode(make_node_config("NODE_A", port=p_a, seed_peers=[f"http://127.0.0.1:{p_b}"]))
    node_b = LiveNode(make_node_config("NODE_B", port=p_b, seed_peers=[f"http://127.0.0.1:{p_a}"]))

    await node_a.start()
    await node_b.start()
    try:
        assert await wait_until(
            lambda: node_a.runtime.peer_manager.get_peer("NODE_B"), timeout=4.0
        )

        # Create initial resource and missing-person record and replicate to Node B
        res = await node_a.runtime.resource_service.create_resource(
            ResourceCreateRequest(
                location="Medical Tent 1",
                resource_type="medical_kits",
                reported_quantity=25,
                unit="kits",
            )
        )
        mp = await node_a.runtime.missing_person_service.report_missing_person(
            MissingPersonCreateRequest(
                person_name="Zainab",
                description="Green scarf",
                last_seen_location="Market Square",
                last_seen_time="11:00",
            )
        )
        assert await wait_until(
            lambda: node_b.runtime.event_repo.get_missing_person(mp["person_report_id"]),
            timeout=4.0,
        )

        # Partition A and B
        node_a.runtime.fault_injector.blocked_peers.add("NODE_B")
        node_b.runtime.fault_injector.blocked_peers.add("NODE_A")

        # Concurrent conflicting resource reports (Section 16.1: 20 kits vs 15 kits)
        await node_a.runtime.resource_service.update_resource(
            res["resource_id"], ResourceUpdateRequest(reported_quantity=20)
        )
        await node_b.runtime.resource_service.update_resource(
            res["resource_id"], ResourceUpdateRequest(reported_quantity=15)
        )

        # Concurrent conflicting missing-person sightings
        await node_a.runtime.missing_person_service.update_missing_person(
            mp["person_report_id"],
            MissingPersonUpdateRequest(last_seen_location="North Gate", status="SIGHTED"),
        )
        await node_b.runtime.missing_person_service.update_missing_person(
            mp["person_report_id"],
            MissingPersonUpdateRequest(last_seen_location="South Shelter", status="SIGHTED"),
        )

        # Heal partition -> anti-entropy reconciles events
        node_a.runtime.fault_injector.blocked_peers.clear()
        node_b.runtime.fault_injector.blocked_peers.clear()

        assert await wait_until(
            lambda: _both_have_conflicts(node_a, node_b, expected_conflicts=2), timeout=6.0
        )

        # Verify both nodes did NOT naively sum inventory (20+15=35) and converged deterministically
        res_a = await node_a.runtime.event_repo.get_resource(res["resource_id"])
        res_b = await node_b.runtime.event_repo.get_resource(res["resource_id"])
        assert res_a is not None and res_b is not None
        assert res_a["has_conflict"] is True
        assert res_b["has_conflict"] is True
        assert res_a["reported_quantity"] == res_b["reported_quantity"]
        assert res_a["reported_quantity"] in (15, 20)
    finally:
        await node_a.stop()
        await node_b.stop()


@pytest.mark.asyncio
async def test_11_remove_peer_remaining_nodes_continue(make_node_config):
    """Test 11: Terminate one node in a 4-node network -> remaining nodes detect failure & keep working."""
    ports = [get_free_port() for _ in range(4)]
    ids = ["NODE_A", "NODE_B", "NODE_C", "NODE_D"]
    urls = [f"http://127.0.0.1:{p}" for p in ports]
    nodes = [
        LiveNode(make_node_config(nid, port=p, seed_peers=urls))
        for nid, p in zip(ids, ports)
    ]

    for n in nodes:
        await n.start()
    try:
        assert await wait_until(
            lambda: node_has_peer(nodes[0], "NODE_B"), timeout=4.0
        )

        # Crash / stop NODE_B completely
        await nodes[1].stop()

        # Remaining nodes detect NODE_B as UNAVAILABLE
        assert await wait_until(
            lambda: peer_is_unavailable(nodes[0], "NODE_B"), timeout=5.0
        )

        # Remaining reachable nodes A, C, D continue creating and replicating SOS events
        sos = await nodes[0].runtime.sos_service.create_sos(
            SOSCreateRequest(
                description="Post-failure emergency",
                latitude=33.7,
                longitude=73.05,
                people_affected=3,
            )
        )
        assert await wait_until(
            lambda: _sos_on_all([nodes[0], nodes[2], nodes[3]], sos["sos_id"]), timeout=4.0
        )
    finally:
        for idx, n in enumerate(nodes):
            if idx != 1:
                await n.stop()


async def _both_have_conflicts(a: LiveNode, b: LiveNode, expected_conflicts: int) -> bool:
    ca = await a.runtime.event_repo.list_conflicts()
    cb = await b.runtime.event_repo.list_conflicts()
    return len(ca) >= expected_conflicts and len(cb) >= expected_conflicts


async def node_has_peer(node: LiveNode, peer_id: str) -> bool:
    return (await node.runtime.peer_manager.get_peer(peer_id)) is not None


async def peer_is_unavailable(node: LiveNode, peer_id: str) -> bool:
    p = await node.runtime.peer_manager.get_peer(peer_id)
    return p is not None and p.status == "UNAVAILABLE"


async def _sos_on_all(nodes: list[LiveNode], sos_id: str) -> bool:
    for n in nodes:
        if (await n.runtime.event_repo.get_sos(sos_id)) is None:
            return False
    return True
