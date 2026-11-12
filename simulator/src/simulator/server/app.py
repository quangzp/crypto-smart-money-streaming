"""Mock Etherscan-replacement API server của Bài 1.

Hai plane tách bạch theo Data API contract v3 (xem docs/design/boundary-contract.md):
- Data plane    (mặc định port 8000): /v3/head · /v3/transfers · /v3/tokens · /healthz
  (+ /v1/* deprecated tới contract v3.2 — phục vụ theo block vật lý)
- Control plane (mặc định port 8001): /control/speed · /control/seek · /control/loop
  · /control/status

Chạy (khuyến nghị — MỘT process, hai port, dùng chung một VirtualClock):
    python -m simulator.server                     # SIM_DB_PATH hoặc --db
Chạy từng plane riêng (chỉ khi debug; hai process = hai clock độc lập,
control sẽ KHÔNG điều khiển được data plane):
    uvicorn simulator.server.app:data_app --port 8000
    uvicorn simulator.server.app:control_app --port 8001
Biến môi trường: SIM_DB_PATH (mặc định ./simulator.db), SIM_SPEED, SIM_START_AT,
SIM_SEED_FILE, SIM_HOST/SIM_PORT/SIM_CONTROL_PORT (xem __main__.py)
"""

from __future__ import annotations

import os
import threading
from pathlib import Path

import yaml
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

from simulator.server.clock import VirtualClock
from simulator.server.v3 import (
    SECONDS_PER_BLOCK,
    CursorError,
    Geometry,
    decode_cursor,
    encode_cursor,
    page_transfers,
)
from simulator.storage.sqlite import (
    TOKEN_WHITELIST,
    block_range,
    block_time_of,
    connect,
    fetch_transfers,
    fetch_whole_blocks,
    get_seed_addresses,
)

SCHEMA_VERSION = "v3"
SCHEMA_VERSION_V1 = "v1"
CHAIN_ID = 1
DEFAULT_LIMIT = 500
DEFAULT_LIMIT_V3 = 1000
MAX_LIMIT = 5000
CLOCK_BLOCKS_PER_SECOND_AT_1X = 1.0


# Đặt ở module level: FastAPI resolve annotation qua global namespace, class local
# trong hàm (kèm `from __future__ import annotations`) sẽ bị hiểu nhầm thành query param.
class SpeedBody(BaseModel):
    speed: float


class SeekBody(BaseModel):
    block: int


class LoopBody(BaseModel):
    enabled: bool


class SimulatorState:
    def __init__(self, db_path: str) -> None:
        self.conn = connect(db_path)
        # Connection dùng chung nhiều thread (FastAPI threadpool) — phải tự
        # serialize: không lock thì query song song có thể trả row sai/null.
        self.db_lock = threading.Lock()
        self.seed_addresses = get_seed_addresses(self.conn) or seed_file_addresses()
        lo, hi = block_range(self.conn)
        speed = float(os.environ.get("SIM_SPEED", CLOCK_BLOCKS_PER_SECOND_AT_1X))
        self.clock = VirtualClock(
            min_block=lo, max_block=hi, speed=speed, start_block=start_block(lo, hi)
        )
        first_time = block_time_of(self.conn, lo) or 0
        last_time = block_time_of(self.conn, hi) or first_time
        self.geometry = Geometry(
            min_block=lo, max_block=hi, span_seconds=last_time - first_time + SECONDS_PER_BLOCK
        )

    def physical_head(self) -> int:
        """Head theo block vật lý — chỉ cho /v1 (không biết replay epoch)."""
        return self.clock.physical(self.clock.head())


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


def create_state(db_path: str | None = None) -> SimulatorState:
    return SimulatorState(db_path or os.environ.get("SIM_DB_PATH", "simulator.db"))


def create_data_app(state: SimulatorState) -> FastAPI:
    app = FastAPI(title="Smart Money Data Simulator — Data Plane", version=SCHEMA_VERSION)

    @app.get("/healthz")
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/v3/head")
    def head_v3() -> dict:
        with state.db_lock:
            head_block = state.clock.head()
        return {"schema_version": SCHEMA_VERSION, "chain_id": CHAIN_ID, "head_block": head_block}

    @app.get("/v3/transfers")
    def transfers_v3(
        from_block: int = Query(ge=0),
        to_block: int | None = Query(default=None, ge=0),
        cursor: str | None = Query(default=None, max_length=512),
        limit: int = Query(default=DEFAULT_LIMIT_V3, ge=1, le=MAX_LIMIT),
    ) -> dict:
        with state.db_lock:
            head = state.clock.head()
            effective_to = head if to_block is None else min(to_block, head)
            if to_block is not None and from_block > to_block:
                raise HTTPException(status_code=422, detail="from_block > to_block")
            if from_block > effective_to:
                raise HTTPException(status_code=422, detail="from_block is beyond simulated head")
            try:
                after = decode_cursor(cursor, from_block, effective_to) if cursor else None
            except CursorError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
            rows, next_key = page_transfers(
                lambda lo, hi, n: fetch_whole_blocks(state.conn, lo, hi, n),
                state.geometry,
                from_block,
                effective_to,
                after,
                limit,
            )
        return {
            "schema_version": SCHEMA_VERSION,
            "chain_id": CHAIN_ID,
            "from_block": from_block,
            "to_block": effective_to,
            "transfers": rows,
            "next_cursor": (
                encode_cursor(from_block, effective_to, next_key) if next_key else None
            ),
            "complete_through_block": effective_to if next_key is None else None,
        }

    @app.get("/v3/tokens")
    def tokens_v3() -> dict:
        return {"schema_version": SCHEMA_VERSION, "whitelist": list(TOKEN_WHITELIST)}

    @app.get("/v1/head")
    def head() -> dict:
        with state.db_lock:
            head_block = state.physical_head()
        return {
            "schema_version": SCHEMA_VERSION_V1,
            "chain_id": CHAIN_ID,
            "head_block": head_block,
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
        with state.db_lock:
            head = state.physical_head()
            effective_to = head if to_block is None else min(to_block, head)
            if from_block > effective_to:
                raise HTTPException(status_code=422, detail="from_block is beyond simulated head")
            rows = fetch_transfers(state.conn, address, from_block, effective_to, limit + 1)
            page, next_cursor = paginate(state.conn, address, rows, limit, effective_to)
        return {
            "schema_version": SCHEMA_VERSION_V1,
            "chain_id": CHAIN_ID,
            "address": address,
            "from_block": from_block,
            "to_block": effective_to,
            "transfers": page,
            "next_cursor": next_cursor,
        }

    @app.get("/v1/tokens")
    def tokens() -> dict:
        return {"schema_version": SCHEMA_VERSION_V1, "whitelist": list(TOKEN_WHITELIST)}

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
