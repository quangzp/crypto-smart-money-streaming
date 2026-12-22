"""Proxy lỗi đặt trước Data API (drill GĐ6, ``tasks/fault-tolerance-plan.md``).

Simulator giữ nguyên (ranh giới AD1): proxy đứng giữa client (poller ``/v1``, batch ingest ``/v3``)
và simulator, chuyển tiếp mọi request rồi **tiêm lỗi** theo cấu hình đổi được lúc chạy:

==================  =====================================================================
``error_rate``      trả ``error_status`` (500/422/429…) thay vì gọi nguồn
``latency_ms``      chờ trước khi trả (tỉ lệ ``latency_rate``)
``duplicate_rate``  chép lại một phần bản ghi trong cùng trang (nguồn gửi trùng)
``replay_rate``     trả ``next_cursor`` = cursor của chính request ⇒ client lấy lại đúng trang
                    đó lần nữa (gửi trùng trang; mỗi trang tối đa một lần — không lặp vô hạn)
``reorder``         đảo thứ tự bản ghi trong trang
``drift_rate``      thêm field lạ vào một phần bản ghi (schema drift ⇒ ``unexpected_field``)
``corrupt_rate``    chép thêm bản ghi USDT sai contract (⇒ DLQ ``token_contract_mismatch``)
``drop_blocks``     giấu bản ghi trong các dải block (giả lập reorg: block đã thấy rồi biến mất)
==================  =====================================================================

``paths`` giới hạn lỗi theo tiền tố đường dẫn (vd. chỉ ``/v3/`` — luồng Batching). Ngẫu nhiên có
``seed`` ⇒ cùng cấu hình, cùng chuỗi request ⇒ cùng lỗi (drill chạy lại được).

Điều khiển: ``GET/PUT /_proxy/faults``, ``GET /_proxy/stats``, ``POST /_proxy/reset``.

``mutate_page`` là hàm thuần — bộ drill offline (``smbatch.drills``) dùng lại đúng hàm này trên
trang lấy thẳng từ simulator, nên lỗi tiêm offline và qua proxy là một.

    python -m simulator.faultproxy --upstream http://localhost:8000 --port 8100
"""

from __future__ import annotations

import argparse
import asyncio
import copy
import random
from collections import Counter
from dataclasses import dataclass, field

import httpx
from fastapi import FastAPI, Request, Response
from pydantic import BaseModel, Field

DRIFT_FIELD = "_proxy_drift"


class Faults(BaseModel):
    paths: list[str] = Field(default_factory=lambda: ["/v1/transfers", "/v3/transfers"])
    error_rate: float = Field(0.0, ge=0, le=1)
    error_status: int = Field(500, ge=400, le=599)
    latency_ms: int = Field(0, ge=0)
    latency_rate: float = Field(1.0, ge=0, le=1)
    duplicate_rate: float = Field(0.0, ge=0, le=1)
    replay_rate: float = Field(0.0, ge=0, le=1)
    reorder: bool = False
    drift_rate: float = Field(0.0, ge=0, le=1)
    corrupt_rate: float = Field(0.0, ge=0, le=1)
    drop_blocks: list[tuple[int, int]] = Field(default_factory=list)
    seed: int = 0

    def applies(self, path: str) -> bool:
        return any(path.startswith(prefix) for prefix in self.paths)


@dataclass
class ProxyState:
    faults: Faults = field(default_factory=Faults)
    rng: random.Random = field(default_factory=lambda: random.Random(0))
    stats: Counter = field(default_factory=Counter)
    replayed: set[tuple] = field(default_factory=set)

    def configure(self, faults: Faults) -> None:
        self.faults = faults
        self.rng = random.Random(faults.seed)
        self.stats = Counter()
        self.replayed = set()


def _dropped(record: dict, ranges: list[tuple[int, int]]) -> bool:
    block = record.get("block_number")
    return isinstance(block, int) and any(lo <= block <= hi for lo, hi in ranges)


def mutate_page(
    body: dict,
    faults: Faults,
    rng: random.Random,
    request_cursor: object = None,
    replayed: set | None = None,
    stats: Counter | None = None,
) -> dict:
    """Tiêm lỗi vào một trang ``{"transfers": [...], "next_cursor": ...}``; trả về bản mới.

    ``request_cursor`` = vị trí của request đã sinh trang (``cursor`` của ``/v3``, ``from_block``
    của ``/v1``): replay đặt ``next_cursor`` về giá trị này. ``replayed`` nhớ trang đã replay.
    """
    stats = stats if stats is not None else Counter()
    records = body.get("transfers")
    if not isinstance(records, list):
        return body
    out = dict(body)
    records = [copy.deepcopy(r) for r in records]

    if faults.drop_blocks:
        kept = [r for r in records if not _dropped(r, faults.drop_blocks)]
        stats["dropped"] += len(records) - len(kept)
        records = kept
    if faults.drift_rate:
        for record in records:
            if isinstance(record, dict) and rng.random() < faults.drift_rate:
                record[DRIFT_FIELD] = rng.randint(0, 1 << 30)
                stats["drifted"] += 1
    if faults.corrupt_rate:
        corrupted = []
        for record in records:
            if isinstance(record, dict) and rng.random() < faults.corrupt_rate:
                bad = copy.deepcopy(record)
                bad["tx_hash"] = f"0x{rng.getrandbits(256):064x}"
                bad["token_symbol"] = "USDT"
                bad["token_address"] = "0x" + "0" * 39 + "1"
                corrupted.append(bad)
                stats["corrupted"] += 1
        records.extend(corrupted)
    if faults.duplicate_rate:
        dups = [copy.deepcopy(r) for r in records if rng.random() < faults.duplicate_rate]
        records.extend(dups)
        stats["duplicated"] += len(dups)
    if faults.reorder and len(records) > 1:
        rng.shuffle(records)
        stats["reordered_pages"] += 1

    out["transfers"] = records
    key = (request_cursor, body.get("next_cursor"))
    seen = replayed if replayed is not None else set()
    if (
        request_cursor is not None
        and faults.replay_rate
        and key not in seen
        and rng.random() < faults.replay_rate
    ):
        seen.add(key)
        out["next_cursor"] = request_cursor
        out["complete_through_block"] = None
        stats["replayed_pages"] += 1
    return out


def _request_cursor(path: str, params: dict) -> object:
    if path.startswith("/v3/"):
        return params.get("cursor")
    if path.startswith("/v1/") and "from_block" in params:
        return int(params["from_block"])
    return None


def create_proxy_app(upstream: str, transport: httpx.AsyncBaseTransport | None = None) -> FastAPI:
    app = FastAPI(title="Smart Money Data API — fault proxy")
    state = ProxyState()
    app.state.proxy = state
    client = httpx.AsyncClient(base_url=upstream.rstrip("/"), transport=transport, timeout=60)

    @app.get("/_proxy/faults")
    def get_faults() -> dict:
        return state.faults.model_dump()

    @app.put("/_proxy/faults")
    def put_faults(faults: Faults) -> dict:
        state.configure(faults)
        return state.faults.model_dump()

    @app.post("/_proxy/reset")
    def reset() -> dict:
        state.configure(Faults())
        return state.faults.model_dump()

    @app.get("/_proxy/stats")
    def get_stats() -> dict:
        return dict(state.stats)

    @app.api_route("/{path:path}", methods=["GET", "POST"])
    async def forward(path: str, request: Request) -> Response:
        path = "/" + path
        faults = state.faults
        hit = faults.applies(path)
        state.stats["requests"] += 1
        if hit and faults.latency_ms and state.rng.random() < faults.latency_rate:
            state.stats["delayed"] += 1
            await asyncio.sleep(faults.latency_ms / 1000)
        if hit and faults.error_rate and state.rng.random() < faults.error_rate:
            state.stats[f"error_{faults.error_status}"] += 1
            return Response(
                content=f'{{"detail":"fault proxy: injected {faults.error_status}"}}',
                status_code=faults.error_status,
                media_type="application/json",
            )
        upstream_response = await client.request(
            request.method, path, params=request.query_params, content=await request.body()
        )
        if not hit or upstream_response.status_code != 200:
            return Response(
                content=upstream_response.content,
                status_code=upstream_response.status_code,
                media_type=upstream_response.headers.get("content-type"),
            )
        body = upstream_response.json()
        mutated = mutate_page(
            body,
            faults,
            state.rng,
            _request_cursor(path, dict(request.query_params)),
            state.replayed,
            state.stats,
        )
        return Response(content=_dumps(mutated), status_code=200, media_type="application/json")

    return app


def _dumps(doc: dict) -> bytes:
    import json

    return json.dumps(doc, separators=(",", ":")).encode()


def main(argv: list[str] | None = None) -> None:
    import uvicorn

    parser = argparse.ArgumentParser(prog="simulator.faultproxy")
    parser.add_argument("--upstream", default="http://localhost:8000")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8100)
    args = parser.parse_args(argv)
    uvicorn.run(create_proxy_app(args.upstream), host=args.host, port=args.port)


if __name__ == "__main__":
    main()
