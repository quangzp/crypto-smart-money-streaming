"""Proxy lỗi (GĐ6): tắt lỗi ⇒ chuyển tiếp nguyên vẹn; mỗi lỗi đúng mô tả, tất định theo seed."""

from __future__ import annotations

import random
from collections import Counter

import httpx
import pytest
from fastapi.testclient import TestClient

from simulator.faultproxy import DRIFT_FIELD, Faults, create_proxy_app, mutate_page
from simulator.server.app import create_data_app


@pytest.fixture()
def proxy(state) -> TestClient:
    upstream = httpx.ASGITransport(app=create_data_app(state))
    return TestClient(create_proxy_app("http://sim", transport=upstream))


def _faults(client: TestClient, **kw) -> None:
    assert client.put("/_proxy/faults", json=kw).status_code == 200


def _drain(client: TestClient, limit: int = 2) -> list[dict]:
    rows, cursor, calls = [], None, 0
    while True:
        params = {"from_block": 100, "to_block": 105, "limit": limit}
        if cursor:
            params["cursor"] = cursor
        page = client.get("/v3/transfers", params=params).json()
        rows += page["transfers"]
        cursor, calls = page["next_cursor"], calls + 1
        assert calls < 50, "replay không được lặp vô hạn"
        if cursor is None:
            return rows


def _key(row: dict) -> str:
    return f"{row['tx_hash']}:{row['log_index']}"


def test_passthrough_without_faults(proxy, data_client):
    for path, params in (
        ("/v3/head", None),
        ("/v3/transfers", {"from_block": 100, "to_block": 105}),
        ("/v1/head", None),
    ):
        assert proxy.get(path, params=params).json() == data_client.get(path, params=params).json()
    upstream_422 = proxy.get("/v3/transfers", params={"from_block": 999})
    assert upstream_422.status_code == 422, "lỗi thật của nguồn đi qua nguyên vẹn"


def test_error_injection_only_on_configured_paths(proxy):
    _faults(proxy, error_rate=1.0, error_status=500, paths=["/v3/transfers"])
    assert proxy.get("/v3/transfers", params={"from_block": 100}).status_code == 500
    assert proxy.get("/v3/head").status_code == 200
    _faults(proxy, error_rate=1.0, error_status=422)
    assert proxy.get("/v3/transfers", params={"from_block": 100}).status_code == 422
    assert proxy.get("/_proxy/stats").json()["error_422"] == 1


def test_replayed_pages_duplicate_but_never_lose_records(proxy, data_client):
    clean = _drain(data_client)
    _faults(proxy, replay_rate=1.0)
    faulty = _drain(proxy)
    assert len(faulty) > len(clean), "trang bị gửi lại ⇒ có bản trùng"
    assert {_key(r) for r in faulty} == {_key(r) for r in clean}, "không mất bản ghi nào"
    assert proxy.get("/_proxy/stats").json()["replayed_pages"] >= 2


def test_duplicate_reorder_drift_are_seeded():
    page = {
        "transfers": [
            {"tx_hash": f"0x{i:064x}", "log_index": 0, "block_number": i} for i in range(200)
        ],
        "next_cursor": "c2",
    }
    faults = Faults(duplicate_rate=0.1, reorder=True, drift_rate=0.2, seed=7)
    stats = Counter()
    first = mutate_page(page, faults, random.Random(7), "c1", set(), stats)
    second = mutate_page(page, faults, random.Random(7), "c1", set())
    assert first == second, "cùng seed ⇒ cùng lỗi"
    rows = first["transfers"]
    assert len(rows) == 200 + stats["duplicated"] and stats["duplicated"] > 0
    assert {_key(r) for r in rows} == {_key(r) for r in page["transfers"]}
    assert [r["block_number"] for r in rows] != sorted(r["block_number"] for r in rows)
    drifted = sum(DRIFT_FIELD in r for r in rows)
    assert 20 <= stats["drifted"] <= 60 and drifted >= stats["drifted"]
    assert DRIFT_FIELD not in page["transfers"][0], "không sửa trang gốc"


def test_drop_blocks_hides_records(proxy):
    _faults(proxy, drop_blocks=[[101, 102]])
    rows = proxy.get("/v3/transfers", params={"from_block": 100, "to_block": 105}).json()
    assert sorted(r["block_number"] for r in rows["transfers"]) == [100, 103, 104, 105]
    assert proxy.get("/_proxy/stats").json()["dropped"] == 2


def test_control_endpoints(proxy):
    assert proxy.put("/_proxy/faults", json={"error_rate": 2}).status_code == 422
    _faults(proxy, latency_ms=1, reorder=True)
    assert proxy.get("/_proxy/faults").json()["reorder"] is True
    proxy.get("/v3/head")
    assert proxy.get("/_proxy/stats").json().get("delayed", 0) == 0, (
        "/v3/head không nằm trong paths"
    )
    proxy.get("/v3/transfers", params={"from_block": 100})
    assert proxy.get("/_proxy/stats").json()["delayed"] == 1
    assert proxy.post("/_proxy/reset").json()["reorder"] is False


def test_corrupt_rate_appends_fake_usdt_deterministically():
    originals = [
        {
            "tx_hash": f"0x{i:064x}",
            "log_index": 0,
            "block_number": i,
            "token_symbol": "ETH",
            "token_address": None,
        }
        for i in range(100)
    ]
    page = {"transfers": originals, "next_cursor": None}
    faults = Faults(corrupt_rate=0.1, seed=7)
    stats = Counter()
    first = mutate_page(page, faults, random.Random(7), None, None, stats)
    second = mutate_page(page, faults, random.Random(7), None, None)
    assert first == second and stats["corrupted"] > 0
    rows = first["transfers"]
    assert len(rows) == len(originals) + stats["corrupted"]
    assert rows[: len(originals)] == originals
    for bad in rows[len(originals) :]:
        assert bad["tx_hash"].startswith("0x") and len(bad["tx_hash"]) == 66
        assert bad["tx_hash"] not in {r["tx_hash"] for r in originals}
        assert bad["token_symbol"] == "USDT" and bad["token_address"] == "0x" + "0" * 39 + "1"
    assert originals[0]["token_symbol"] == "ETH"
