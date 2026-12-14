from __future__ import annotations

import asyncio

import pytest

from rescuenet.application.schemas import ResourceCreateRequest, SOSCreateRequest
from rescuenet.storage.event_repository import compress_to_ranges, compute_missing_ranges
from tests.conftest import LiveNode, get_free_port, wait_until


def test_gap_aware_range_compression_and_diff():
    """Unit test: Anti-entropy detects mid-sequence gaps rather than relying only on max sequence."""
    local = {"NODE_A": compress_to_ranges([1, 2, 3, 7, 8, 10])}
    remote = {"NODE_A": compress_to_ranges(list(range(1, 13))), "NODE_B": [[1, 4]]}
    assert local["NODE_A"] == [[1, 3], [7, 8], [10, 10]]

    missing = compute_missing_ranges(local, remote)
    assert missing == {
        "NODE_A": [[4, 6], [9, 9], [11, 12]],
        "NODE_B": [[1, 4]],
    }


@pytest.mark.asyncio
async def test_4_and_5_disconnect_and_reconnect_recovery_sync(make_node_config):
    """Tests 4 & 5: Disconnect Node C; A & B keep operating; reconnect C -> anti-entropy repairs C."""
    p_a, p_b, p_c = get_free_port(), get_free_port(), get_free_port()
    urls = [f"http://127.0.0.1:{p_a}", f"http://127.0.0.1:{p_b}", f"http://127.0.0.1:{p_c}"]

    node_a = LiveNode(make_node_config("NODE_A", port=p_a, seed_peers=urls))
    node_b = LiveNode(make_node_config("NODE_B", port=p_b, seed_peers=urls))
    node_c = LiveNode(make_node_config("NODE_C", port=p_c, seed_peers=urls))

    await node_a.start()
    await node_b.start()
    await node_c.start()
    try:
        assert await wait_until(
            lambda: node_a.runtime.peer_manager.get_peer("NODE_C"), timeout=4.0
        )

        # Simulate Node C disconnecting from the network (partition both ways)
        node_c.runtime.fault_injector.wifi_disabled = True

        # Wait for A to suspect/mark C unavailable while A & B continue working
        assert await wait_until(
            lambda: _peer_is_down(node_a, "NODE_C"), timeout=4.0
        )

        # Create events on A and B while C is offline, plus a local event on C itself!
        await node_a.runtime.sos_service.create_sos(
            SOSCreateRequest(description="Flood in Zone 1", latitude=33.6, longitude=73.0, people_affected=5)
        )
        await node_b.runtime.resource_service.create_resource(
            ResourceCreateRequest(location="Depot B", resource_type="drinking_water", reported_quantity=100, unit="liters")
        )
        await node_c.runtime.sos_service.create_sos(
            SOSCreateRequest(description="Offline SOS created on isolated Node C", latitude=33.61, longitude=73.01, people_affected=1)
        )

        # A & B should have each other's events (2), while C only has its own local event (1)
        assert await wait_until(
            lambda: _converged([node_a, node_b], expected_count=2), timeout=4.0
        )
        assert await node_c.runtime.event_repo.get_event_count() == 1

        # Reconnect Node C -> anti-entropy repairs all missed events bidirectionally!
        node_c.runtime.fault_injector.wifi_disabled = False

        assert await wait_until(
            lambda: _converged([node_a, node_b, node_c], expected_count=3), timeout=6.0
        )
    finally:
        await node_a.stop()
        await node_b.stop()
        await node_c.stop()


@pytest.mark.asyncio
async def test_12_five_node_network_partition_and_convergence(make_node_config):
    """Test 12: Split 5 nodes into {A,B} and {C,D,E}, create events on both sides, heal -> full convergence."""
    ports = [get_free_port() for _ in range(5)]
    ids = ["NODE_A", "NODE_B", "NODE_C", "NODE_D", "NODE_E"]
    urls = [f"http://127.0.0.1:{p}" for p in ports]
    nodes = [
        LiveNode(make_node_config(nid, port=p, seed_peers=urls))
        for nid, p in zip(ids, ports)
    ]

    for n in nodes:
        await n.start()
    try:
        # Wait for initial discovery
        assert await wait_until(
            lambda: _min_peers(nodes, 3), timeout=5.0
        )

        # Partition into group1 = {A, B} and group2 = {C, D, E}
        g1 = {"NODE_A", "NODE_B"}
        g2 = {"NODE_C", "NODE_D", "NODE_E"}
        for n in nodes:
            if n.config.node_id in g1:
                n.runtime.fault_injector.blocked_peers.update(g2)
            else:
                n.runtime.fault_injector.blocked_peers.update(g1)

        # Create 2 events in group1 and 3 events in group2
        await nodes[0].runtime.sos_service.create_sos(
            SOSCreateRequest(description="G1 SOS 1", latitude=33.1, longitude=73.1, people_affected=2)
        )
        await nodes[1].runtime.sos_service.create_sos(
            SOSCreateRequest(description="G1 SOS 2", latitude=33.2, longitude=73.2, people_affected=3)
        )
        await nodes[2].runtime.sos_service.create_sos(
            SOSCreateRequest(description="G2 SOS 1", latitude=33.3, longitude=73.3, people_affected=1)
        )
        await nodes[3].runtime.sos_service.create_sos(
            SOSCreateRequest(description="G2 SOS 2", latitude=33.4, longitude=73.4, people_affected=4)
        )
        await nodes[4].runtime.sos_service.create_sos(
            SOSCreateRequest(description="G2 SOS 3", latitude=33.5, longitude=73.5, people_affected=2)
        )

        # Verify partitions remain isolated (G1 has 2 events, G2 has 3 events)
        async def _groups_isolated() -> bool:
            return (await _converged(nodes[:2], 2)) and (await _converged(nodes[2:], 3))

        assert await wait_until(_groups_isolated, timeout=4.0)

        # Heal partition across all 5 nodes
        for n in nodes:
            n.runtime.fault_injector.blocked_peers.clear()

        # All 5 nodes must eventually converge to the exact same 5-event set!
        assert await wait_until(
            lambda: _converged(nodes, expected_count=5), timeout=7.0
        )
    finally:
        for n in nodes:
            await n.stop()


async def _peer_is_down(node: LiveNode, peer_id: str) -> bool:
    p = await node.runtime.peer_manager.get_peer(peer_id)
    return p is not None and p.status in ("SUSPECTED", "UNAVAILABLE")


async def _event_count_eq(node: LiveNode, count: int) -> bool:
    return (await node.runtime.event_repo.get_event_count()) == count


async def _min_peers(nodes: list[LiveNode], minimum: int) -> bool:
    for n in nodes:
        if len(await n.runtime.peer_manager.get_all_peers()) < minimum:
            return False
    return True


async def _converged(nodes: list[LiveNode], expected_count: int) -> bool:
    sets = [await n.runtime.event_repo.get_all_event_ids() for n in nodes]
    if len(sets[0]) != expected_count:
        return False
    return all(s == sets[0] for s in sets)
