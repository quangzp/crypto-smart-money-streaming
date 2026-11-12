"""Data API v3 — ``/v3/transfers`` theo khoảng block (boundary-contract §2.2, §3, §5.2).

DB nhỏ 10 block vật lý (1000–1009, L = 10) đủ các ca bắt buộc của §2.4:
block 1002 có 7 bản ghi (> limit 5), cặp trùng ``(1004, 0)`` khác tx_hash (native
ETH), 1 contract creation (block 1006). Golden fixtures ``fixtures/data_api_v3/``
là đầu ra thật của server — chạy ``UPDATE_GOLDEN=1 pytest`` để sinh lại.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from simulator.server.app import SimulatorState, create_data_app
from simulator.storage.sqlite import connect, upsert_transfers

GOLDEN_DIR = Path(__file__).parent / "fixtures" / "data_api_v3"
MIN_BLOCK = 1000
MAX_BLOCK = 1009
BASE_TIME = 1_727_300_000
USDT = "0xdac17f958d2ee523a2206206994597c13d831ec7"
FROM = "0x" + "aa" * 20
TO = "0x" + "bb" * 20


def _row(seq: int, block: int, log_index: int, **overrides) -> dict:
    row = {
        "tx_hash": "0x" + f"{seq:064x}",
        "log_index": log_index,
        "block_number": block,
        "block_time": BASE_TIME + (block - MIN_BLOCK) * 12,
        "from_address": FROM,
        "to_address": TO,
        "token_symbol": "USDT",
        "token_address": USDT,
        "amount_raw": str(1_000_000 * (seq + 1)),
        "decimals": 6,
    }
    row.update(overrides)
    return row


def _dataset() -> list[dict]:
    rows = [_row(seq, block, 0) for seq, block in enumerate((1000, 1001, 1003, 1005, 1007, 1009))]
    # block 1002: 7 bản ghi (> limit 5), chèn lệch thứ tự log_index
    rows += [_row(100 + i, 1002, log_index) for i, log_index in enumerate((6, 0, 3, 1, 5, 2, 4))]
    # cặp trùng (block_number, log_index) khác tx_hash — native ETH đều log_index 0
    eth = {"token_symbol": "ETH", "token_address": None, "decimals": 18}
    rows += [_row(200, 1004, 0, **eth), _row(201, 1004, 0, **eth)]
    # contract creation
    rows += [_row(300, 1006, 0, to_address=None, **eth)]
    # block 1008: 1 bản ghi
    rows += [_row(400, 1008, 1)]
    return rows


@pytest.fixture()
def v3_state(tmp_path) -> SimulatorState:
    db_path = tmp_path / "v3.db"
    conn = connect(db_path)
    upsert_transfers(conn, _dataset())
    conn.close()
    state = SimulatorState(str(db_path))
    state.clock.set_speed(0.000001)
    state.clock.seek(MAX_BLOCK)
    return state


@pytest.fixture()
def client(v3_state) -> TestClient:
    return TestClient(create_data_app(v3_state))


def _drain(client: TestClient, from_block: int, to_block: int, limit: int) -> list[dict]:
    pages = []
    cursor = None
    while True:
        params = {"from_block": from_block, "to_block": to_block, "limit": limit}
        if cursor:
            params["cursor"] = cursor
        response = client.get("/v3/transfers", params=params)
        assert response.status_code == 200, response.text
        body = response.json()
        pages.append(body)
        cursor = body["next_cursor"]
        if cursor is None:
            return pages


def _keys(pages: list[dict]) -> list[tuple[int, int, str]]:
    return [
        (t["block_number"], t["log_index"], t["tx_hash"])
        for page in pages
        for t in page["transfers"]
    ]


def _check_golden(name: str, pages: list[dict]) -> None:
    path = GOLDEN_DIR / name
    text = json.dumps(pages, indent=2, sort_keys=True) + "\n"
    if os.environ.get("UPDATE_GOLDEN"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8", newline="\n")
    assert path.read_text(encoding="utf-8") == text, f"lệch golden {name}"


def test_head_v3(client: TestClient) -> None:
    body = client.get("/v3/head").json()
    assert body == {"schema_version": "v3", "chain_id": 1, "head_block": MAX_BLOCK}


def test_multipage_total_order_no_dup_no_stall(client: TestClient) -> None:
    pages = _drain(client, MIN_BLOCK, MAX_BLOCK, limit=5)
    keys = _keys(pages)
    assert keys == sorted(keys), "§3.1 sort theo khóa tổng"
    assert len(keys) == len(set(keys)) == len(_dataset()), "không trùng, không thiếu"
    assert len(pages) >= 3, "block 1002 (7 bản ghi) > limit 5 vẫn tiến qua được"
    assert all(page["complete_through_block"] is None for page in pages[:-1])
    assert pages[-1]["complete_through_block"] == MAX_BLOCK
    _check_golden("range_multipage.json", pages)


def test_duplicate_block_log_index_and_contract_creation_served(client: TestClient) -> None:
    keys = _keys(_drain(client, 1004, 1006, limit=1000))
    assert [k[:2] for k in keys].count((1004, 0)) == 2
    transfers = _drain(client, 1006, 1006, limit=10)[0]["transfers"]
    assert transfers[0]["to_address"] is None


def test_to_block_clamped_by_head(client: TestClient) -> None:
    body = client.get("/v3/transfers", params={"from_block": 1000, "to_block": 99_999}).json()
    assert body["to_block"] == MAX_BLOCK


def test_errors_422(client: TestClient) -> None:
    beyond = client.get("/v3/transfers", params={"from_block": MAX_BLOCK + 1})
    assert beyond.status_code == 422
    inverted = client.get("/v3/transfers", params={"from_block": 1005, "to_block": 1001})
    assert inverted.status_code == 422
    first = client.get(
        "/v3/transfers", params={"from_block": 1000, "to_block": 1009, "limit": 2}
    ).json()
    wrong_range = client.get(
        "/v3/transfers",
        params={"from_block": 1001, "to_block": 1009, "cursor": first["next_cursor"]},
    )
    assert wrong_range.status_code == 422
    garbage = client.get("/v3/transfers", params={"from_block": 1000, "cursor": "!!"})
    assert garbage.status_code == 422
    too_big = client.get("/v3/transfers", params={"from_block": 1000, "limit": 5001})
    assert too_big.status_code == 422


def test_replay_epoch_new_events_and_monotonic_time(v3_state, client: TestClient) -> None:
    """§5.2: vòng 2 sinh dedup_key mới, block_number/block_time tiếp tục tăng."""
    v3_state.clock.set_loop(True)
    v3_state.clock.seek(MAX_BLOCK + 10)  # hết epoch 1
    epoch0 = [t for page in _drain(client, 1000, 1009, 5) for t in page["transfers"]]
    epoch1 = [t for page in _drain(client, 1010, 1019, 5) for t in page["transfers"]]
    assert len(epoch0) == len(epoch1)
    keys0 = {(t["tx_hash"], t["log_index"]) for t in epoch0}
    keys1 = {(t["tx_hash"], t["log_index"]) for t in epoch1}
    assert not keys0 & keys1, "mỗi vòng là event mới"
    assert min(t["block_number"] for t in epoch1) > max(t["block_number"] for t in epoch0)
    assert min(t["block_time"] for t in epoch1) > max(t["block_time"] for t in epoch0)
    boundary = _drain(client, 1007, 1012, limit=5)
    keys = _keys(boundary)
    assert keys == sorted(keys)
    _check_golden("range_epoch_boundary.json", boundary)


def test_deterministic_across_speeds(v3_state, client: TestClient, monkeypatch) -> None:
    """§3.3: cùng tham số → cùng response, không phụ thuộc tốc độ đồng hồ."""
    import simulator.server.clock as clock_module

    now = {"t": 0.0}
    monkeypatch.setattr(clock_module.time, "monotonic", lambda: now["t"])
    params = {"from_block": 1000, "to_block": 1005, "limit": 4}
    v3_state.clock.set_speed(1.0)
    slow = client.get("/v3/transfers", params=params).content
    v3_state.clock.set_speed(100.0)
    now["t"] += 1.0
    fast = client.get("/v3/transfers", params=params).content
    assert slow == fast
