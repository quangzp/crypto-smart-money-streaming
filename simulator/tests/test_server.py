"""Integration test Data Plane + Control Plane qua TestClient (không cần network)."""

from __future__ import annotations

from fastapi.testclient import TestClient

from simulator.storage.sqlite import upsert_transfers

from .conftest import ADDRESS_A


def test_head_returns_max_block(data_client: TestClient) -> None:
    body = data_client.get("/v1/head").json()
    assert body["schema_version"] == "v1"
    assert body["chain_id"] == 1
    assert body["head_block"] == 105


def test_transfers_sorted_and_filtered_by_address(data_client: TestClient) -> None:
    body = data_client.get("/v1/transfers", params={"address": ADDRESS_A, "from_block": 0}).json()
    blocks = [transfer["block_number"] for transfer in body["transfers"]]
    assert blocks == sorted(blocks)
    assert all(
        ADDRESS_A in (transfer["from_address"], transfer["to_address"])
        for transfer in body["transfers"]
    )


def test_to_block_capped_by_clock(data_client: TestClient) -> None:
    body = data_client.get(
        "/v1/transfers", params={"address": ADDRESS_A, "from_block": 0, "to_block": 999}
    ).json()
    assert body["to_block"] == 105


def test_pagination_cursor(data_client: TestClient) -> None:
    first = data_client.get(
        "/v1/transfers", params={"address": ADDRESS_A, "from_block": 100, "limit": 1}
    ).json()
    assert first["next_cursor"] is not None
    second = data_client.get(
        "/v1/transfers",
        params={"address": ADDRESS_A, "from_block": first["next_cursor"], "limit": 10},
    ).json()
    first_keys = {(t["tx_hash"], t["log_index"]) for t in first["transfers"]}
    second_keys = {(t["tx_hash"], t["log_index"]) for t in second["transfers"]}
    # v1: trang kết thúc trọn block, next_cursor = block kế tiếp (exclusive) → không re-serve
    assert not first_keys & second_keys


def test_unknown_seed_address_rejected(data_client: TestClient) -> None:
    response = data_client.get(
        "/v1/transfers", params={"address": "0x" + "ff" * 20, "from_block": 0}
    )
    assert response.status_code == 422
    assert "seed" in response.json()["detail"]


def test_invalid_address_rejected(data_client: TestClient) -> None:
    response = data_client.get("/v1/transfers", params={"address": "0x123", "from_block": 0})
    assert response.status_code == 422


def test_from_block_beyond_head_is_422(data_client: TestClient) -> None:
    response = data_client.get("/v1/transfers", params={"address": ADDRESS_A, "from_block": 500})
    assert response.status_code == 422


def test_control_speed_and_status(control_client: TestClient) -> None:
    body = control_client.post("/control/speed", json={"speed": 100.0}).json()
    assert body["speed"] == 100.0
    status = control_client.get("/control/status").json()
    assert status["max_block"] == 105


def test_control_seek_clamped(control_client: TestClient) -> None:
    body = control_client.post("/control/seek", json={"block": 999}).json()
    assert body["head_block"] == 105


def test_control_loop_toggle(control_client: TestClient) -> None:
    body = control_client.post("/control/loop", json={"enabled": True}).json()
    assert body["loop"] is True


def test_head_moves_at_configured_speed(
    state, data_client: TestClient, control_client: TestClient, monkeypatch
) -> None:
    # fake monotonic: không phụ thuộc overhead TestClient/wall-time (flaky trên máy chậm)
    import simulator.server.clock as clock_module

    now = {"t": 0.0}
    monkeypatch.setattr(clock_module.time, "monotonic", lambda: now["t"])
    control_client.post("/control/seek", json={"block": 100})
    control_client.post("/control/speed", json={"speed": 100.0})
    before = data_client.get("/v1/head").json()["head_block"]
    now["t"] += 0.03  # 30ms ở 100 block/giây = +3 block
    after = data_client.get("/v1/head").json()["head_block"]
    assert before == 100
    assert after == 103


def test_same_window_identical_at_1x_and_100x(
    state, data_client: TestClient, control_client: TestClient, monkeypatch
) -> None:
    """AC T2.2 + contract §4.3: serve cùng window ở 1x và 100x → kết quả identical."""
    import simulator.server.clock as clock_module

    now = {"t": 0.0}
    monkeypatch.setattr(clock_module.time, "monotonic", lambda: now["t"])
    params = {"address": ADDRESS_A, "from_block": 100, "to_block": 103}
    control_client.post("/control/speed", json={"speed": 1.0})
    at_1x = data_client.get("/v1/transfers", params=params).json()
    control_client.post("/control/speed", json={"speed": 100.0})
    now["t"] += 1.0  # 100x chạy 1s: head chạy tới clamp 105, window [100,103] không đổi
    at_100x = data_client.get("/v1/transfers", params=params).json()
    assert at_1x == at_100x


def test_implicit_head_window_identical_across_speeds(
    state, data_client: TestClient, control_client: TestClient, monkeypatch
) -> None:
    """AC T2.2: to_block mặc định (= head) — cùng head thì 1x và 100x ra identical."""
    import simulator.server.clock as clock_module

    now = {"t": 0.0}
    monkeypatch.setattr(clock_module.time, "monotonic", lambda: now["t"])
    params = {"address": ADDRESS_A, "from_block": 100}
    control_client.post("/control/speed", json={"speed": 1.0})
    control_client.post("/control/seek", json={"block": 103})
    at_1x = data_client.get("/v1/transfers", params=params).json()
    control_client.post("/control/speed", json={"speed": 100.0})
    control_client.post("/control/seek", json={"block": 103})
    at_100x = data_client.get("/v1/transfers", params=params).json()
    assert at_1x["to_block"] == 103
    assert at_1x == at_100x


def _add_multi_log_rows(state) -> None:
    """Cùng block nhiều log_index, chèn lệch thứ tự — chống test narcotic (SQL phải sort)."""
    rows = [
        {
            "tx_hash": "0x" + f"{(block_number * 100 + log_index):064x}",
            "log_index": log_index,
            "block_number": block_number,
            "block_time": 1727300000 + (block_number - 100) * 12 + log_index,
            "from_address": ADDRESS_A,
            "to_address": "0x" + "cc" * 20,
            "token_symbol": "USDC",
            "token_address": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            "amount_raw": str(1000 + log_index),
            "decimals": 6,
        }
        for block_number in range(100, 106)
        for log_index in (5, 2)  # chèn 5 trước 2: thứ tự DB ≠ thứ tự trả về
    ]
    upsert_transfers(state.conn, rows)


def test_transfers_ordered_by_block_and_log_index(state, data_client: TestClient) -> None:
    """AC T2.2 + contract §4.1: kết quả sort theo (block_number, log_index) tăng dần."""
    _add_multi_log_rows(state)
    body = data_client.get("/v1/transfers", params={"address": ADDRESS_A, "from_block": 100}).json()
    keys = [(t["block_number"], t["log_index"]) for t in body["transfers"]]
    assert keys == sorted(keys)
    assert len(set(keys)) == len(keys)


def test_pagination_preserves_ordering(state, data_client: TestClient) -> None:
    """AC T2.2: kéo nhiều trang vẫn đủ window, dedup ra đúng 18 key tăng dần.

    Contract §2.2: cursor = block của bản ghi cuối → block biên được re-serve
    (dedup phía Bài 2). limit=5 > rows/block (3) — cùng giả định tiến triển với
    guard `next_cursor <= cursor` của poller T2.1 (poller.py).
    """
    _add_multi_log_rows(state)
    seen: set[tuple[int, int]] = set()
    last_from_block = -1
    cursor: int | None = 100
    while cursor is not None:
        body = data_client.get(
            "/v1/transfers",
            params={"address": ADDRESS_A, "from_block": cursor, "limit": 5},
        ).json()
        page_keys = [(t["block_number"], t["log_index"]) for t in body["transfers"]]
        assert page_keys == sorted(page_keys), "mỗi trang phải tăng dần"
        assert body["from_block"] > last_from_block, "cursor phải tiến về trước"
        last_from_block = body["from_block"]
        seen.update(page_keys)
        cursor = body["next_cursor"]
    expected = {(block, log_index) for block in range(100, 106) for log_index in (0, 2, 5)}
    assert seen == expected, "ghép các trang (dedup) phải đủ đúng window"


def test_pagination_walks_every_row_once(data_client: TestClient) -> None:
    keys: list[tuple[str, int]] = []
    cursor = 0
    while cursor is not None:
        page = data_client.get(
            "/v1/transfers", params={"address": ADDRESS_A, "from_block": cursor, "limit": 2}
        ).json()
        keys += [(t["tx_hash"], t["log_index"]) for t in page["transfers"]]
        cursor = page["next_cursor"]
    assert len(keys) == len(set(keys)) == 6


def test_seed_file_fallback(tmp_path, monkeypatch) -> None:
    from simulator.server.app import seed_file_addresses

    seeds = tmp_path / "seeds.yaml"
    seeds.write_text('addresses:\n  - address: "0xAB"\n', encoding="utf-8")
    monkeypatch.setenv("SIM_SEED_FILE", str(seeds))
    assert seed_file_addresses() == {"0xab"}


def test_start_block_env(monkeypatch) -> None:
    from simulator.server.app import start_block

    monkeypatch.setenv("SIM_START_AT", "-10")
    assert start_block(100, 200) == 190
    monkeypatch.setenv("SIM_START_AT", "5")
    assert start_block(100, 200) == 100
    monkeypatch.setenv("SIM_START_AT", "max")
    assert start_block(100, 200) == 200
