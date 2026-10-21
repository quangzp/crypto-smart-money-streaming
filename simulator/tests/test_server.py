from __future__ import annotations

import time

from fastapi.testclient import TestClient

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
    state, data_client: TestClient, control_client: TestClient
) -> None:
    control_client.post("/control/seek", json={"block": 100})
    control_client.post("/control/speed", json={"speed": 100.0})
    before = data_client.get("/v1/head").json()["head_block"]
    time.sleep(0.03)
    after = data_client.get("/v1/head").json()["head_block"]
    assert before == 100
    assert after > before
    assert after <= 105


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
