from __future__ import annotations

import httpx
import pytest

from rescuenet.application.schemas import EventEnvelope
from rescuenet.node.identity import NodeIdentity
from rescuenet.node.main import create_app


@pytest.mark.asyncio
async def test_1_create_sos_and_domain_records_locally(make_app):
    """Test 1: Create SOS (and resource/volunteer/missing person) on Node A and verify local storage."""
    app = make_app("NODE_A", port=8101, role="RESPONDER")
    runtime = app.state.runtime
    await runtime.start()
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Dashboard serves HTML
            dash = await client.get("/")
            assert dash.status_code == 200
            assert "RESCUENET" in dash.text

            # Create SOS
            resp = await client.post(
                "/api/sos",
                json={
                    "description": "Person trapped in damaged building",
                    "latitude": 33.6844,
                    "longitude": 73.0479,
                    "people_affected": 2,
                    "medical_required": True,
                    "priority": "CRITICAL",
                },
            )
            assert resp.status_code == 201
            sos = resp.json()
            assert sos["origin_node"] == "NODE_A"
            assert sos["event_id"] == "NODE_A:000001"
            assert sos["status"] == "OPEN"
            assert sos["logical_clock"] == 1
            assert sos["vector_clock"] == {"NODE_A": 1}

            # Verify Ed25519 signature in stored event log
            events = (await client.get("/api/system/events")).json()
            assert len(events) == 1
            assert NodeIdentity.verify_event_signature(events[0], runtime.identity.public_key_b64)

            # Update SOS status as RESPONDER
            upd = await client.post(
                f"/api/sos/{sos['sos_id']}/status",
                json={"status": "IN_PROGRESS"},
            )
            assert upd.status_code == 200
            assert upd.json()["status"] == "IN_PROGRESS"

            # Resources, Volunteers, Missing Persons
            r = await client.post(
                "/api/resources",
                json={
                    "location": "Camp Alpha",
                    "resource_type": "medical_kits",
                    "reported_quantity": 20,
                    "unit": "kits",
                },
            )
            assert r.status_code == 201
            assert r.json()["available_quantity"] == 20

            v = await client.post(
                "/api/volunteers",
                json={
                    "name": "Dr. Sara",
                    "skills": "Trauma Care",
                    "location": "Camp Alpha",
                    "status": "AVAILABLE",
                },
            )
            assert v.status_code == 201

            mp = await client.post(
                "/api/missing-persons",
                json={
                    "person_name": "Bilal",
                    "description": "Red backpack",
                    "last_seen_location": "Central Station",
                    "last_seen_time": "10:15",
                },
            )
            assert mp.status_code == 201

            status = (await client.get("/api/system/status")).json()
            assert status["event_count"] == 5
            assert status["sequence_number"] == 5
    finally:
        await runtime.stop()


@pytest.mark.asyncio
async def test_6_duplicate_event_idempotency_and_tamper_rejection(make_node_config):
    """Test 6: Receiving the same event twice does not apply it twice; tampered signatures are rejected."""
    cfg_a = make_node_config("NODE_A", port=8101, role="RESPONDER")
    cfg_b = make_node_config("NODE_B", port=8102, role="NODE")
    app_a = create_app(cfg_a)
    app_b = create_app(cfg_b)
    rt_a, rt_b = app_a.state.runtime, app_b.state.runtime
    await rt_a.start()
    await rt_b.start()
    try:
        ev = await rt_a.event_repo.create_local_event(
            event_type="SOS_CREATED",
            entity_id=None,
            payload={
                "description": "Bridge collapsed",
                "latitude": 33.7,
                "longitude": 73.1,
                "people_affected": 4,
                "medical_required": True,
            },
            priority="CRITICAL",
        )

        # First ingestion succeeds
        res1 = await rt_b.event_repo.ingest_remote_event(ev, source_node="NODE_A")
        assert res1.accepted is True
        assert res1.is_duplicate is False

        # Second identical ingestion is suppressed idempotently
        res2 = await rt_b.event_repo.ingest_remote_event(ev, source_node="NODE_A")
        assert res2.accepted is False
        assert res2.is_duplicate is True
        assert len(await rt_b.event_repo.list_sos()) == 1

        # Tampered event payload fails Ed25519 signature check
        tampered = EventEnvelope(**{**ev.model_dump(), "event_id": "NODE_A:000999", "sequence_number": 999})
        res3 = await rt_b.event_repo.ingest_remote_event(tampered, source_node="NODE_A")
        assert res3.accepted is False
        assert res3.reason == "invalid_signature"

        # Non-RESPONDER role cannot update SOS status
        with pytest.raises(PermissionError):
            await rt_b.event_repo.create_local_event(
                event_type="SOS_STATUS_UPDATED",
                entity_id=ev.entity_id,
                payload={"status": "RESOLVED"},
            )
    finally:
        await rt_a.stop()
        await rt_b.stop()


@pytest.mark.asyncio
async def test_10_node_restart_persists_events_and_sequence(make_node_config):
    """Test 10: Restarting a node preserves all events, projections, and monotonic sequence numbers."""
    cfg = make_node_config("NODE_RESTART", port=8105, role="RESPONDER")

    app1 = create_app(cfg)
    rt1 = app1.state.runtime
    await rt1.start()
    ev1 = await rt1.event_repo.create_local_event(
        event_type="SOS_CREATED",
        entity_id=None,
        payload={
            "description": "Power outage at clinic",
            "latitude": 33.65,
            "longitude": 73.02,
            "people_affected": 10,
            "medical_required": True,
        },
        priority="HIGH",
    )
    assert ev1.event_id == "NODE_RESTART:000001"
    pub1 = rt1.identity.public_key_b64
    await rt1.stop()

    # Restart with same config & SQLite database
    app2 = create_app(cfg)
    rt2 = app2.state.runtime
    await rt2.start()
    try:
        assert rt2.identity.public_key_b64 == pub1
        sos_list = await rt2.event_repo.list_sos()
        assert len(sos_list) == 1
        assert sos_list[0]["description"] == "Power outage at clinic"

        # Next event continues sequence monotonically (no duplicate IDs!)
        ev2 = await rt2.event_repo.create_local_event(
            event_type="RESOURCE_REPORTED",
            entity_id=None,
            payload={
                "location": "Clinic",
                "resource_type": "drinking_water",
                "reported_quantity": 50,
                "unit": "liters",
            },
        )
        assert ev2.event_id == "NODE_RESTART:000002"
        assert ev2.logical_clock == 2
    finally:
        await rt2.stop()
