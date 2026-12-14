from __future__ import annotations

import asyncio
import logging
from typing import Any

from rescuenet.api.websocket import DashboardWebSocketManager
from rescuenet.application.event_service import EventService
from rescuenet.application.missing_person_service import MissingPersonService
from rescuenet.application.resource_service import ResourceService
from rescuenet.application.sos_service import SOSService
from rescuenet.application.volunteer_service import VolunteerService
from rescuenet.distributed.gossip import GossipEngine
from rescuenet.distributed.metrics import NodeMetrics
from rescuenet.networking.message_queue import PersistentMessageQueue
from rescuenet.networking.message_router import MessageRouter
from rescuenet.networking.peer_discovery import PeerDiscovery
from rescuenet.networking.peer_manager import PeerManager
from rescuenet.networking.transport_manager import TransportManager
from rescuenet.networking.wifi_transport import WiFiTransport
from rescuenet.node.config import NodeConfig
from rescuenet.node.fault_injector import FaultInjector
from rescuenet.node.identity import NodeIdentity, TrustRegistry
from rescuenet.storage.database import DatabaseManager
from rescuenet.storage.event_repository import EventRepository

logger = logging.getLogger("rescuenet.runtime")


class NodeRuntime:
    """Complete self-contained runtime for a single independent RescueNet node."""

    def __init__(self, config: NodeConfig) -> None:
        self.config = config
        self.identity = NodeIdentity(
            node_id=config.node_id,
            role=config.role,
            keys_dir=config.resolved_keys_dir,
        )
        self.trust_registry = TrustRegistry(
            registry_path=config.resolved_trust_registry_path,
            auto_trust=config.auto_trust_on_first_use,
        )
        self.fault_injector = FaultInjector()
        self.metrics = NodeMetrics(node_id=config.node_id)
        self.ws_manager = DashboardWebSocketManager()

        self.db = DatabaseManager(config.resolved_db_path)
        self.event_repo = EventRepository(
            db=self.db,
            identity=self.identity,
            trust_registry=self.trust_registry,
            require_signature=config.require_signature,
            default_ttl=config.default_ttl,
        )

        # Networking & distributed subsystems
        self.peer_manager = PeerManager(
            local_node_id=config.node_id,
            db=self.db,
            trust_registry=self.trust_registry,
            on_peer_recovering=self._handle_peer_recovering,
        )
        self.message_queue = PersistentMessageQueue(
            db=self.db,
            base_backoff_sec=config.retry_base_backoff_sec,
            max_backoff_sec=config.retry_max_backoff_sec,
            expiry_sec=config.message_expiry_sec,
        )
        self.wifi_transport = WiFiTransport(
            config=config,
            fault_injector=self.fault_injector,
            metrics=self.metrics,
        )
        self.ble_transport: Any = None
        self.ble_sim_transport: Any = None
        self.transport_manager = TransportManager(
            local_node_id=config.node_id,
            peer_manager=self.peer_manager,
            metrics=self.metrics,
            wifi_transport=self.wifi_transport,
        )
        self.gossip = GossipEngine(
            config=config,
            transport_manager=self.transport_manager,
            message_queue=self.message_queue,
            metrics=self.metrics,
        )
        self.message_router = MessageRouter(
            local_node_id=config.node_id,
            event_repo=self.event_repo,
            peer_manager=self.peer_manager,
            fault_injector=self.fault_injector,
            metrics=self.metrics,
            on_forward=self.gossip.forward_event,
            on_send_ack=self.transport_manager.send_ack_to_peer,
            on_ui_notify=self.ws_manager.broadcast,
        )
        self.peer_discovery = PeerDiscovery(
            config=config,
            identity=self.identity,
            event_repo=self.event_repo,
            peer_manager=self.peer_manager,
            wifi_transport=self.wifi_transport,
        )
        self.failure_detector: Any = None
        self.anti_entropy: Any = None

        self.event_service = EventService(
            repository=self.event_repo,
            metrics=self.metrics,
            on_disseminate=self._handle_local_disseminate,
            on_ui_notify=self.ws_manager.broadcast,
        )
        self.sos_service = SOSService(self.event_service)
        self.resource_service = ResourceService(self.event_service)
        self.volunteer_service = VolunteerService(self.event_service)
        self.missing_person_service = MissingPersonService(self.event_service)

        self._bg_tasks: list[asyncio.Task[Any]] = []
        self._started = False

    async def _handle_local_disseminate(self, envelope: Any) -> None:
        if self.gossip is not None:
            await self.gossip.disseminate_local_event(envelope)

    async def _handle_peer_recovering(self, peer: Any) -> None:
        """Triggered automatically when a previously UNAVAILABLE/SUSPECTED peer comes back."""
        if not self._started:
            return
        try:
            if self.anti_entropy is not None:
                await self.anti_entropy.sync_with_peer(peer)
            if self._started:
                await self.peer_manager.set_status(peer.node_id, "ONLINE")
                await self.ws_manager.broadcast("peer_recovered", {"node_id": peer.node_id})
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if self._started:
                logger.debug("Peer recovery sync failed for %s: %s", peer.node_id, exc)

    async def start(self) -> None:
        if self._started:
            return
        await self.event_repo.initialize()
        await self.peer_manager.load_from_db()
        await self.wifi_transport.start()
        await self.peer_discovery.start()

        # Start optional Phase 5 BLE adapters if enabled (before FailureDetector so it can probe BLE peers)
        if self.config.ble_mode in ("sim", "both"):
            try:
                from rescuenet.networking.ble_sim_transport import SimulatedBLETransport

                self.ble_sim_transport = SimulatedBLETransport(
                    config=self.config,
                    peer_manager=self.peer_manager,
                    fault_injector=self.fault_injector,
                    metrics=self.metrics,
                    on_event_received=self.message_router.handle_incoming_event,
                    on_ack_received=self._handle_ble_ack,
                    on_heartbeat_received=self._handle_ble_heartbeat,
                )
                await self.ble_sim_transport.start()
                self.transport_manager.add_ble_adapter(self.ble_sim_transport)
            except ImportError:
                pass

        if self.config.ble_mode in ("real", "both"):
            try:
                from rescuenet.networking.ble_transport import BleakBLETransport

                self.ble_transport = BleakBLETransport(
                    config=self.config,
                    peer_manager=self.peer_manager,
                    fault_injector=self.fault_injector,
                    metrics=self.metrics,
                )
                await self.ble_transport.start()
                self.transport_manager.add_ble_adapter(self.ble_transport)
            except ImportError:
                pass

        # Start Phase 4 subsystems
        try:
            from rescuenet.distributed.anti_entropy import AntiEntropyEngine
            from rescuenet.distributed.failure_detector import FailureDetector

            self.anti_entropy = AntiEntropyEngine(
                config=self.config,
                db=self.db,
                event_repo=self.event_repo,
                peer_manager=self.peer_manager,
                wifi_transport=self.wifi_transport,
                message_router=self.message_router,
                metrics=self.metrics,
                on_ui_notify=self.ws_manager.broadcast,
            )
            self.failure_detector = FailureDetector(
                config=self.config,
                event_repo=self.event_repo,
                peer_manager=self.peer_manager,
                wifi_transport=self.wifi_transport,
                ble_transport=self.ble_sim_transport,
                on_ui_notify=self.ws_manager.broadcast,
            )
        except ImportError:
            pass

        # Spawn background asyncio loops
        self.spawn_task(self.peer_discovery.run_discovery_loop(), "discovery")
        self.spawn_task(self.gossip.run_retry_loop(), "retry_queue")
        if self.failure_detector is not None:
            self.spawn_task(self.failure_detector.run_loop(), "failure_detector")
        if self.anti_entropy is not None:
            self.spawn_task(self.anti_entropy.run_loop(), "anti_entropy")

        self._started = True
        logger.info(
            "RescueNet node %s (%s) started at %s [db=%s]",
            self.config.node_id,
            self.config.role,
            self.config.base_url,
            self.config.resolved_db_path,
        )

    async def _handle_ble_ack(self, ack: Any) -> None:
        stored = await self.event_repo.record_acknowledgement(ack)
        if stored:
            self.metrics.acks_received += 1
        await self.message_queue.mark_acknowledged(
            event_id=ack.event_id,
            peer_id=ack.acknowledging_node,
            ack_type=ack.acknowledgement_type,
        )

    async def _handle_ble_heartbeat(self, hb: Any) -> None:
        if self.fault_injector.is_peer_blocked(hb.node_id):
            return
        await self.peer_manager.touch_peer(hb.node_id)

    async def stop(self) -> None:
        if not self._started:
            return
        for task in self._bg_tasks:
            task.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()

        await self.peer_discovery.stop()
        if self.ble_sim_transport is not None:
            await self.ble_sim_transport.stop()
        if self.ble_transport is not None:
            await self.ble_transport.stop()
        await self.wifi_transport.stop()
        await self.db.close()
        self._started = False
        logger.info("RescueNet node %s stopped cleanly.", self.config.node_id)

    def spawn_task(self, coro: Any, name: str) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro, name=f"{self.config.node_id}:{name}")
        self._bg_tasks.append(task)
        return task

    async def get_status_snapshot(self) -> dict[str, Any]:
        seq, l_clock, v_clock = await self.event_repo.get_clocks()
        event_count = await self.event_repo.get_event_count()
        peers = await self.peer_manager.list_peers()
        pending_count = await self.message_queue.count_active()
        conflicts = await self.event_repo.list_conflicts()
        open_conflicts = sum(1 for c in conflicts if c["status"] == "OPEN")

        transports = []
        if self.config.enable_wifi and not self.fault_injector.wifi_disabled:
            transports.append("wifi")
        if self.config.ble_mode != "off" and not self.fault_injector.ble_disabled:
            transports.append(f"ble({self.config.ble_mode})")

        return {
            "node_id": self.config.node_id,
            "node_name": self.config.node_name,
            "role": self.config.role,
            "public_key": self.identity.public_key_b64,
            "base_url": self.config.base_url,
            "sequence_number": seq,
            "logical_clock": l_clock,
            "vector_clock": v_clock,
            "event_count": event_count,
            "peer_count": len(peers),
            "online_peers": sum(1 for p in peers if p.get("status") == "ONLINE"),
            "pending_messages": pending_count,
            "open_conflicts": open_conflicts,
            "active_transports": transports,
            "faults": self.fault_injector.to_dict(),
        }
