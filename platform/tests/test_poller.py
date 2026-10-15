"""Poller ingestion — unit/integration test (không cần broker hay mạng).

FakeApi bắt chước đúng ngữ nghĩa Data API v1 (cursor = block bản ghi cuối,
refetch từ cursor được dedup phía consumer); LoggingSink thay Kafka.
"""

from __future__ import annotations

import gzip
import json

import pytest
from prometheus_client import generate_latest

from smplatform.ingest.api import CircuitBreaker
from smplatform.ingest.metrics import PollerMetrics
from smplatform.ingest.poller import Poller, load_addresses
from smplatform.ingest.prices import PriceTable
from smplatform.ingest.rawzone import RawZone
from smplatform.ingest.sink import LoggingSink
from smplatform.ingest.state import connect, get_watermark, set_watermark

ADDR_FUND = "0x" + "aa" * 20
ADDR_CEX = "0x" + "bb" * 20
USDT = "0xdac17f958d2ee523a2206206994597c13d831ec7"


def _raw(
    index: int,
    block: int,
    **overrides,
) -> dict:
    row = {
        "tx_hash": "0x" + f"{index:064x}",
        "log_index": 0,
        "block_number": block,
        "block_time": 1727300100 + block * 12,
        "from_address": ADDR_FUND,
        "to_address": ADDR_CEX,
        "token_symbol": "USDT",
        "token_address": USDT,
        "amount_raw": "1500000000",  # 1500 USDT
        "decimals": 6,
    }
    row.update(overrides)
    return row


class FakeApi:
    """Mô phỏng Data API v1: slice theo block range, cursor = block bản ghi cuối."""

    def __init__(self, head: int, rows: list[dict], page_size: int = 500) -> None:
        self.head_block_value = head
        self.rows = sorted(rows, key=lambda r: (r["block_number"], r["log_index"]))
        self.page_size = page_size
        self.calls: list[tuple[str, int]] = []

    def head_block(self) -> int:
        return self.head_block_value

    def transfers(self, address: str, from_block: int, to_block: int) -> dict:
        self.calls.append((address, from_block))
        window = [
            r
            for r in self.rows
            if (r["from_address"] == address or r["to_address"] == address)
            and from_block <= r["block_number"] <= to_block
        ]
        page = window[: self.page_size]
        has_more = len(window) > self.page_size
        next_cursor = page[-1]["block_number"] if has_more and page else None
        return {
            "schema_version": "v1",
            "chain_id": 1,
            "address": address,
            "from_block": from_block,
            "to_block": to_block,
            "transfers": page,
            "next_cursor": next_cursor,
        }


def _prices() -> PriceTable:
    return PriceTable({"USDT": {"2024-09-25": 1.0}, "ETH": {"2024-09-25": 2500.0}})


def _make(tmp_path, api, **kwargs) -> Poller:
    defaults = dict(
        api=api,
        addresses=[ADDR_FUND],
        sink=LoggingSink(),
        prices=_prices(),
        state_conn=connect(tmp_path / "state.db"),
        raw_zone=RawZone(tmp_path / "raw"),
        bronze_uri=str(tmp_path / "bronze"),
    )
    defaults.update(kwargs)
    return Poller(**defaults)


def test_poll_happy_path_produces_and_bronze(tmp_path) -> None:
    api = FakeApi(head=101, rows=[_raw(1, 100), _raw(2, 101)])
    poller = _make(tmp_path, api)
    stats = poller.poll_once()
    assert stats.sink.produced == 2
    assert all(address == ADDR_FUND for address, _ in poller.sink.messages)
    # payload đúng contract Transfer v1
    payload = json.loads(poller.sink.messages[0][1])
    assert payload["schema_version"] == "v1"
    assert payload["token_symbol"] == "USDT"
    assert payload["value_usd"] == pytest.approx(1500.0)
    assert get_watermark(poller.conn, ADDR_FUND) == 102
    assert stats.bronze_rows == 2


def test_resume_does_not_refetch_or_duplicate(tmp_path) -> None:
    api = FakeApi(head=101, rows=[_raw(1, 100), _raw(2, 101)])
    poller = _make(tmp_path, api)
    poller.poll_once()
    calls_after_first = len(api.calls)
    messages_after_first = len(poller.sink.messages)
    poller.poll_once()
    assert len(api.calls) == calls_after_first  # không fetch lại
    assert len(poller.sink.messages) == messages_after_first  # không trùng


def test_pagination_boundary_refetch_dedup(tmp_path) -> None:
    # 3 records / page_size 2 → 2 trang; block 102 có bản ghi bị refetch ở trang sau
    rows = [_raw(1, 100), _raw(2, 102, log_index=0), _raw(3, 102, log_index=1)]
    api = FakeApi(head=102, rows=rows, page_size=2)
    poller = _make(tmp_path, api)
    stats = poller.poll_once()
    assert len(api.calls) == 2  # 2 trang
    assert stats.sink.produced == 3  # không mất, không trùng
    keys = [json.loads(p)["tx_hash"] for _, p in poller.sink.messages]
    assert len(keys) == len(set(keys))
    assert get_watermark(poller.conn, ADDR_FUND) == 103


def test_invalid_record_dropped_with_reason_metric(tmp_path) -> None:
    bad = _raw(1, 100, tx_hash="0x" + "AB" * 32)  # uppercase vi phạm pattern
    api = FakeApi(head=100, rows=[bad, _raw(2, 100)])
    metrics = PollerMetrics()
    poller = _make(tmp_path, api, metrics=metrics)
    poller.poll_once()
    assert poller.sink.stats.produced == 1
    assert poller.sink.stats.rejected == 1
    assert len(poller.sink.messages) == 1  # bản lỗi không tới sink
    text = generate_latest(metrics.registry).decode("utf-8")
    assert 'sm_poller_gate_rejected_total{reason="invalid"} 1.0' in text
    # bản ghi lỗi không vào bronze
    from smplatform.ingest.bronze import read_bronze

    assert len(read_bronze(str(tmp_path / "bronze"))) == 1


def test_contract_creation_quarantined_but_in_bronze(tmp_path) -> None:
    creation = _raw(
        1,
        100,
        to_address=None,
        token_symbol="ETH",
        token_address=None,
        amount_raw="5000000000000000000",
        decimals=18,
    )
    api = FakeApi(head=100, rows=[creation])
    poller = _make(tmp_path, api)
    poller.poll_once()
    assert poller.sink.stats.produced == 0  # không vào topic chính
    assert poller.sink.stats.quarantined == 1
    from smplatform.ingest.bronze import read_bronze

    bronze = read_bronze(str(tmp_path / "bronze"))
    assert len(bronze) == 1
    assert bronze[0]["to_address"] is None
    assert bronze[0]["value_usd"] == pytest.approx(2500.0 * 5)  # 5 ETH × $2500


def test_raw_zone_written_before_gate(tmp_path) -> None:
    api = FakeApi(head=100, rows=[_raw(1, 100)])
    poller = _make(tmp_path, api)
    poller.poll_once()
    files = list((tmp_path / "raw").rglob("*.json.gz"))
    assert len(files) == 1
    with gzip.open(files[0], "rt", encoding="utf-8") as fh:
        saved = json.load(fh)
    assert saved["transfers"][0]["tx_hash"] == _raw(1, 100)["tx_hash"]


def test_source_rewind_replays_from_head(tmp_path) -> None:
    api = FakeApi(head=100, rows=[_raw(1, 100)])
    poller = _make(tmp_path, api)
    set_watermark(poller.conn, ADDR_FUND, 500)  # mô phỏng loop/seek về đầu
    poller.poll_once()
    assert poller.sink.stats.produced == 1  # replay — consumer dedup theo dedup_key
    assert get_watermark(poller.conn, ADDR_FUND) == 101


def test_stablecoin_fallback_and_forward_fill(tmp_path) -> None:
    api = FakeApi(head=100, rows=[_raw(1, 100)])
    poller = _make(tmp_path, api)
    stats = poller.poll_once()
    payload = json.loads(poller.sink.messages[0][1])
    # giá USDT ngày 2024-09-26 (block_time) chưa có trong bảng → fallback $1.0
    assert payload["price_usd"] == 1.0
    assert payload["value_usd"] == pytest.approx(1500.0)
    assert stats.sink.produced == 1


def test_load_addresses_from_yaml(tmp_path) -> None:
    doc = tmp_path / "seeds.yaml"
    doc.write_text(
        "addresses:\n  - address: 0x" + "a" * 40 + "\n    entity_name: Test\n",
        encoding="utf-8",
    )
    assert load_addresses(doc) == ["0x" + "a" * 40]


def test_circuit_breaker_opens_after_consecutive_failures() -> None:
    breaker = CircuitBreaker(threshold=3, cooldown_sec=60.0)
    assert breaker.allow(now=0.0)
    breaker.on_failure(0.0)
    breaker.on_failure(1.0)
    assert breaker.allow(now=2.0)
    breaker.on_failure(2.0)
    assert breaker.open
    assert not breaker.allow(now=10.0)
    assert breaker.allow(now=62.0)  # half-open sau cooldown
    breaker.on_success()
    assert breaker.allow(now=63.0)
