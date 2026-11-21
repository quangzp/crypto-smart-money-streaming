"""Lambda D1: tầng phục vụ gộp ``alerts`` (Real-time) với ``alerts_final`` (Batching)."""

from __future__ import annotations

from fastapi.testclient import TestClient

from smplatform.serving.api import create_app
from smplatform.serving.lambda_view import merge_alerts
from smplatform.serving.repositories.memory import MemoryRepository
from smplatform.serving.service import MetricsService


def _alert(tx: str, ts: int, value: float = 5e6, entity: str = "Jump Trading", **extra) -> dict:
    return {
        "ts": ts,
        "tx_hash": tx,
        "log_index": 0,
        "token": "USDT",
        "from_address": "0x" + "11" * 20,
        "from_entity": entity,
        "to_address": "0x" + "22" * 20,
        "to_entity": "Binance",
        "amount": value,
        "value_usd": value,
        "severity": "CRITICAL",
        **extra,
    }


def test_final_wins_and_batch_only_alerts_appear() -> None:
    provisional = [_alert("0xa", 300), _alert("0xb", 200), _alert("0xc", 100)]
    final = [
        _alert("0xa", 300, severity="HIGH", signal_state="final"),
        _alert("0xb", 200, signal_state="retracted", retract_reason="rule_not_met"),
        _alert("0xd", 400, signal_state="final"),  # Real-time bỏ lỡ
    ]
    merged = merge_alerts(provisional, final)
    assert [(a["tx_hash"], a["signal_state"]) for a in merged] == [
        ("0xd", "final"),
        ("0xa", "final"),
        ("0xb", "retracted"),
        ("0xc", "provisional"),
    ]
    assert merged[1]["severity"] == "HIGH", "bản chốt thay hẳn bản provisional"


def test_provisional_written_again_cannot_downgrade() -> None:
    """Stream ghi lại ``alerts`` (replay/tính lại ngày) không làm mất trạng thái đã chốt."""
    final = [_alert("0xa", 300, signal_state="final")]
    for _ in range(3):
        merged = merge_alerts([_alert("0xa", 300, severity="HIGH")], final)
        assert merged == [final[0]]


def test_api_exposes_state_and_ignores_retracted_in_top_entities(labels) -> None:
    repo = MemoryRepository(
        {},
        [_alert("0xa", 300, entity="Wintermute"), _alert("0xb", 200, entity="Wintermute")],
        {},
        final_alerts=[
            _alert("0xb", 200, entity="Wintermute", signal_state="retracted"),
            _alert("0xd", 400, entity="Jump Trading", signal_state="final"),
        ],
        finalized_through=250,
    )
    client = TestClient(create_app(MetricsService(repo, labels), web_dir="/nonexistent"))
    body = client.get("/api/v1/alerts").json()
    assert [(a["tx_hash"], a["signal_state"]) for a in body["items"]] == [
        ("0xd", "final"),
        ("0xa", "provisional"),
        ("0xb", "retracted"),
    ]
    assert body["finalized_through"] == 250
    top = {t["entity"]: t["alerts"] for t in body["top_entities"]}
    assert top == {"Jump Trading": 1, "Wintermute": 1}
