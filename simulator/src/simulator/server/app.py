from __future__ import annotations

import os
from pathlib import Path

import yaml
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from simulator.server.clock import VirtualClock
from simulator.storage.sqlite import (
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


class SpeedBody(BaseModel):
    speed: float


class SeekBody(BaseModel):
    block: int


class LoopBody(BaseModel):
    enabled: bool


class SimulatorState:
    def __init__(self, db_path: str) -> None:
        self.conn = connect(db_path)
        self.seed_addresses = get_seed_addresses(self.conn) or seed_file_addresses()
        lo, hi = block_range(self.conn)
        speed = float(os.environ.get("SIM_SPEED", CLOCK_BLOCKS_PER_SECOND_AT_1X))
        self.clock = VirtualClock(
            min_block=lo, max_block=hi, speed=speed, start_block=start_block(lo, hi)
        )


def seed_file_addresses() -> set[str]:
    """DB crawl bằng backfill không có bảng seed → dùng danh bạ YAML (SIM_SEED_FILE)."""
    path = Path(os.environ.get("SIM_SEED_FILE", "config/seed_addresses.yaml"))
    if not path.exists():
        return set()
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    return {row["address"].lower() for row in doc["addresses"]}


def start_block(lo: int, hi: int) -> int | None:
    """SIM_START_AT: min (mặc định) | max | số block | -N (N block trước max)."""
    at = os.environ.get("SIM_START_AT", "min")
    if at == "max":
        return hi
    if at.lstrip("-").isdigit():
        n = int(at)
        return min(hi, max(lo, hi + n if n < 0 else n))
    return None


def paginate(
    conn, address: str, rows: list[dict], limit: int, to_block: int
) -> tuple[list[dict], int | None]:
    """Trang luôn kết thúc trọn một block; next_cursor là block kế tiếp (exclusive)."""
    if len(rows) <= limit:
        return rows, None
    last = rows[limit - 1]["block_number"]
    page = [r for r in rows[:limit] if r["block_number"] < last]
    if not page:
        page = fetch_transfers(conn, address, last, last, MAX_LIMIT * 10)
    nxt = page[-1]["block_number"] + 1
    return page, nxt if nxt <= to_block else None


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
        page, next_cursor = paginate(state.conn, address, rows, limit, effective_to)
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
