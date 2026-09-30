"""Shared fixtures: SQLite nạp sẵn 6 transfers (block 100–105) + 2 app client."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from simulator.db import connect, upsert_seed_addresses, upsert_transfers
from simulator.server.app import SimulatorState, create_control_app, create_data_app

ADDRESS_A = "0x" + "aa" * 20
ADDRESS_B = "0x" + "bb" * 20


def _seed(db_path) -> None:
    conn = connect(db_path)
    upsert_seed_addresses(
        conn,
        [
            {"address": ADDRESS_A, "source_label": "test-fund"},
            {"address": ADDRESS_B, "source_label": "test-cex"},
        ],
    )
    rows = [
        {
            "tx_hash": "0x" + f"{index:064x}",
            "log_index": 0,
            "block_number": 100 + index,
            "block_time": 1727300000 + index * 12,
            "from_address": ADDRESS_A if index % 2 == 0 else ADDRESS_B,
            "to_address": ADDRESS_B if index % 2 == 0 else ADDRESS_A,
            "token_symbol": "USDT",
            "token_address": "0xdac17f958d2ee523a2206206994597c13d831ec7",
            "amount_raw": str(1000 + index),
            "decimals": 6,
        }
        for index in range(6)
    ]
    upsert_transfers(conn, rows)
    conn.close()


@pytest.fixture()
def state(tmp_path):
    db_path = tmp_path / "sim.db"
    _seed(db_path)
    state = SimulatorState(str(db_path))
    state.clock.set_speed(0.000001)
    state.clock.seek(105)
    return state


@pytest.fixture()
def data_client(state) -> TestClient:
    return TestClient(create_data_app(state))


@pytest.fixture()
def control_client(state) -> TestClient:
    return TestClient(create_control_app(state))
