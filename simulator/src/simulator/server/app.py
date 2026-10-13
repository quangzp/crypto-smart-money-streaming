"""Mock Etherscan-replacement API server của Bài 1.

Hai plane tách bạch theo Data API contract v1 (xem docs/design/boundary-contract.md):
- Data plane    (mặc định port 8000): /v1/head · /v1/transfers · /healthz
- Control plane (mặc định port 8001): /control/speed · /control/seek · /control/loop
  · /control/status

Chạy:
    uvicorn simulator.server.app:data_app --port 8000
    uvicorn simulator.server.app:control_app --port 8001
Biến môi trường: SIM_DB_PATH (mặc định ./simulator.db)
"""

from __future__ import annotations

import os

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from simulator.clock import VirtualClock
from simulator.db import (
    TOKEN_WHITELIST,
    block_range,
    connect,
    fetch_transfers,
    get_seed_addresses,
)

SCHEMA_VERSION = "v1"
CHAIN_ID = 1
DEFAULT_LIMIT = 500
MAX_LIMIT = 5000
CLOCK_BLOCKS_PER_SECOND_AT_1X = 1.0


class SimulatorState:
    def __init__(self, db_path: str) -> None:
        self.conn = connect(db_path)
        self.seed_addresses = get_seed_addresses(self.conn)
        lo, hi = block_range(self.conn)
        # SIM_SPEED / SIM_START_AT (min|max): cấu hình khi chạy như dịch vụ trên cluster
        # — mặc định giữ
        # hành vi cũ (bắt đầu từ block nhỏ nhất, 1 block/giây)
        speed = float(os.environ.get("SIM_SPEED", CLOCK_BLOCKS_PER_SECOND_AT_1X))
        start = hi if os.environ.get("SIM_START_AT") == "max" else None
        self.clock = VirtualClock(min_block=lo, max_block=hi, speed=speed, start_block=start)


def create_state() -> SimulatorState:
    return SimulatorState(os.environ.get("SIM_DB_PATH", "simulator.db"))


def create_data_app(state: SimulatorState) -> FastAPI:
    app = FastAPI(title="Smart Money Data Simulator — Data Plane", version=SCHEMA_VERSION)

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/v1/head")
    def head() -> dict:
        return {
            "schema_version": SCHEMA_VERSION,
            "chain_id": CHAIN_ID,
            "head_block": state.clock.head(),
        }

    @app.get("/v1/transfers")
    def transfers(
        address: str = Query(pattern=r"^0x[0-9a-f]{40}$"),
        from_block: int = Query(ge=0),
        to_block: int | None = Query(default=None, ge=0),
        limit: int = Query(default=DEFAULT_LIMIT, ge=1, le=MAX_LIMIT),
    ) -> dict:
        if address not in state.seed_addresses:
            raise HTTPException(status_code=422, detail="unknown seed address")
        effective_to = state.clock.head() if to_block is None else min(to_block, state.clock.head())
        if from_block > effective_to:
            raise HTTPException(status_code=422, detail="from_block is beyond simulated head")
        rows = fetch_transfers(state.conn, address, from_block, effective_to, limit + 1)
        has_more = len(rows) > limit
        page = rows[:limit]
        next_cursor = page[-1]["block_number"] if has_more and page else None
        return {
            "schema_version": SCHEMA_VERSION,
            "chain_id": CHAIN_ID,
            "address": address,
            "from_block": from_block,
            "to_block": effective_to,
            "transfers": page,
            "next_cursor": next_cursor,
        }

    @app.get("/v1/tokens")
    def tokens() -> dict:
        return {"schema_version": SCHEMA_VERSION, "whitelist": list(TOKEN_WHITELIST)}

    return app


def create_control_app(state: SimulatorState) -> FastAPI:
    app = FastAPI(title="Smart Money Data Simulator — Control Plane", version=SCHEMA_VERSION)

    class SpeedBody(BaseModel):
        speed: float

    class SeekBody(BaseModel):
        block: int

    class LoopBody(BaseModel):
        enabled: bool

    @app.get("/control/status")
    def status() -> dict:
        return state.clock.status()

    @app.post("/control/speed")
    def set_speed(body: SpeedBody) -> dict:
        try:
            state.clock.set_speed(body.speed)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return state.clock.status()

    @app.post("/control/seek")
    def seek(body: SeekBody) -> dict:
        head = state.clock.seek(body.block)
        return {"head_block": head}

    @app.post("/control/loop")
    def set_loop(body: LoopBody) -> dict:
        state.clock.set_loop(body.enabled)
        return state.clock.status()

    return app


_state = create_state()
data_app = create_data_app(_state)
control_app = create_control_app(_state)
