"""Determinism: cùng window (to_block cố định ≤ head) ở speed khác nhau → identical."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from simulator.server.app import SimulatorState, create_data_app

from .conftest import ADDRESS_A, _seed

HEAD_BLOCK = 105


def _client(db_path: Path, speed: float) -> TestClient:
    state = SimulatorState(str(db_path))
    state.clock.set_speed(speed)
    state.clock.seek(HEAD_BLOCK)
    return TestClient(create_data_app(state))


def test_same_window_identical_across_speeds(tmp_path) -> None:
    db = tmp_path / "d.db"
    _seed(db)
    params = {"address": ADDRESS_A, "from_block": 100, "to_block": 104, "limit": 10}
    slow = _client(db, 0.000001).get("/v1/transfers", params=params)
    fast = _client(db, 100.0).get("/v1/transfers", params=params)
    assert slow.status_code == fast.status_code == 200
    assert slow.content == fast.content


def test_same_window_identical_after_seek(tmp_path) -> None:
    db = tmp_path / "d.db"
    _seed(db)
    params = {"address": ADDRESS_A, "from_block": 100, "to_block": 103, "limit": 10}
    before = _client(db, 1.0).get("/v1/transfers", params=params)
    after = _client(db, 1.0).get("/v1/transfers", params=params)
    assert before.content == after.content
