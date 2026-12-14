from __future__ import annotations

import argparse
import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Optional

import uvicorn
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from rescuenet.api.routes import build_api_router
from rescuenet.node.config import NodeConfig
from rescuenet.node.runtime import NodeRuntime

DASHBOARD_DIR = Path(__file__).resolve().parent.parent / "dashboard"


def create_app(config: Optional[NodeConfig] = None) -> FastAPI:
    """Create a FastAPI application hosting one independent RescueNet node."""
    cfg = config or NodeConfig()
    runtime = NodeRuntime(cfg)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await runtime.start()
        try:
            yield
        finally:
            await runtime.stop()

    app = FastAPI(
        title=f"RescueNet Node — {cfg.node_id}",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.runtime = runtime
    app.include_router(build_api_router())

    # Include internal P2P router when available (Phase 2+)
    try:
        from rescuenet.api.internal_routes import build_internal_router

        app.include_router(build_internal_router())
    except ImportError:
        pass

    if DASHBOARD_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(DASHBOARD_DIR)), name="static")

        @app.get("/", include_in_schema=False)
        async def serve_dashboard():
            return FileResponse(str(DASHBOARD_DIR / "index.html"))

    return app


def parse_args() -> NodeConfig:
    parser = argparse.ArgumentParser(description="Run an independent RescueNet P2P node.")
    parser.add_argument("--node-id", default="NODE_A")
    parser.add_argument("--name", default=None)
    parser.add_argument("--role", choices=["RESPONDER", "NODE"], default="RESPONDER")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--advertise-host", default=None)
    parser.add_argument("--data-dir", default="data")
    parser.add_argument("--peers", nargs="*", default=[])
    parser.add_argument("--udp-discovery", action="store_true")
    parser.add_argument("--ble-mode", choices=["off", "sim", "real", "both"], default="off")
    parser.add_argument("--ble-sim-port", type=int, default=0)
    parser.add_argument("--ble-neighbors", nargs="*", default=[])
    parser.add_argument("--ble-mtu", type=int, default=64)
    parser.add_argument("--gossip-mode", choices=["flood", "fanout"], default="fanout")
    parser.add_argument("--gossip-fanout", type=int, default=3)
    args = parser.parse_args()

    return NodeConfig(
        node_id=args.node_id,
        node_name=args.name or f"RescueNet {args.node_id}",
        role=args.role,
        host=args.host,
        port=args.port,
        advertise_host=args.advertise_host or ("127.0.0.1" if args.host == "0.0.0.0" else args.host),
        data_dir=args.data_dir,
        seed_peers=args.peers,
        enable_udp_discovery=args.udp_discovery,
        ble_mode=args.ble_mode,
        ble_sim_port=args.ble_sim_port,
        ble_sim_neighbors=args.ble_neighbors,
        ble_mtu=args.ble_mtu,
        gossip_mode=args.gossip_mode,
        gossip_fanout=args.gossip_fanout,
    )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    cfg = parse_args()
    app = create_app(cfg)
    uvicorn.run(app, host=cfg.host, port=cfg.port, log_level="info")


if __name__ == "__main__":
    main()
