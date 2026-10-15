"""Batch ingest (T3.0b) — không cần mạng/Docker: FakeApi mô phỏng ``/v3`` (cursor khóa tổng,
trang nhỏ), ``InMemoryRangeStore`` + ``PriceTable`` + raw zone/bronze trên thư mục tạm.

AC T3.0b được kiểm: không đọc vượt ``head − N``; kill giữa chừng → chạy lại đủ row (bronze
có thể trùng, dedup_key đủ); raw zone giữ đủ response (1 file/trang, chạy lại ghi đè);
contract creation vào bronze và đếm lý do riêng; bản sai schema bỏ + đếm; số lần gọi API
không phụ thuộc số ví (chỉ phụ thuộc số dải/trang).
"""

from __future__ import annotations

import pytest
from prometheus_client import generate_latest

from smplatform.ingest.batch_ingest import BatchIngestWorker
from smplatform.ingest.bronze import read_bronze
from smplatform.ingest.metrics import IngestMetrics
from smplatform.ingest.prices import PriceTable
from smplatform.ingest.ranges import InMemoryRangeStore
from smplatform.ingest.rawzone import RawZone

USDT = "0xdac17f958d2ee523a2206206994597c13d831ec7"
START = 1000


def _raw(seq: int, block: int, log_index: int = 0, **overrides) -> dict:
    row = {
        "tx_hash": "0x" + f"{seq:064x}",
        "log_index": log_index,
        "block_number": block,
        "block_time": 1_727_300_000 + (block - START) * 12,
        "from_address": "0x" + f"{seq % 7 + 1:040x}",
        "to_address": "0x" + "bb" * 20,
        "token_symbol": "USDT",
        "token_address": USDT,
        "amount_raw": str(1_000_000 * (seq + 1)),
        "decimals": 6,
    }
    row.update(overrides)
    return row


class FakeApi:
    """``/v3``: sort theo khóa tổng, cursor exclusive, ``next_cursor`` null khi hết khoảng."""

    def __init__(self, head: int, rows: list[dict], fail_on_call: int | None = None) -> None:
        self.head = head
        self.rows = sorted(rows, key=lambda r: (r["block_number"], r["log_index"], r["tx_hash"]))
        self.calls: list[tuple[int, int, str | None]] = []
        self.head_calls = 0
        self.fail_on_call = fail_on_call

    def head_block_v3(self) -> int:
        self.head_calls += 1
        return self.head

    def transfers_range(self, from_block, to_block, cursor=None, limit=5000) -> dict:
        self.calls.append((from_block, to_block, cursor))
        if self.fail_on_call is not None and len(self.calls) == self.fail_on_call:
            raise ConnectionError("nguồn rớt giữa chừng")
        window = [r for r in self.rows if from_block <= r["block_number"] <= to_block]
        if cursor:
            after = tuple(cursor.split("|"))
            window = [
                r
                for r in window
                if (r["block_number"], r["log_index"], r["tx_hash"])
                > (int(after[0]), int(after[1]), after[2])
            ]
        page, rest = window[:limit], window[limit:]
        next_cursor = None
        if rest:
            last = page[-1]
            next_cursor = f"{last['block_number']}|{last['log_index']}|{last['tx_hash']}"
        return {
            "schema_version": "v3",
            "from_block": from_block,
            "to_block": to_block,
            "transfers": page,
            "next_cursor": next_cursor,
            "complete_through_block": to_block if next_cursor is None else None,
        }


def _dataset() -> list[dict]:
    rows = [_raw(seq, START + seq) for seq in range(10)]  # block 1000..1009
    rows += [_raw(100 + i, 1003, log_index=i + 1) for i in range(6)]  # block 1003 dày: 7 bản ghi
    return rows


def _keys(records: list[dict]) -> set[tuple[str, int]]:
    return {(r["tx_hash"], r["log_index"]) for r in records}


@pytest.fixture()
def env(tmp_path):
    return {
        "raw": RawZone(tmp_path / "raw"),
        "bronze": str(tmp_path / "bronze"),
        "metrics": IngestMetrics(),
    }


def _worker(api, env, store=None, **kwargs) -> BatchIngestWorker:
    return BatchIngestWorker(
        api=api,
        store=store or InMemoryRangeStore(start_block=START, range_blocks=4),
        prices=PriceTable(),
        raw_zone=env["raw"],
        bronze_uri=env["bronze"],
        confirmations=kwargs.pop("confirmations", 2),
        metrics=env["metrics"],
        owner="test",
        page_limit=kwargs.pop("page_limit", 3),
        storage_options=None,
        **kwargs,
    )


def test_never_reads_beyond_head_minus_n(env) -> None:
    api = FakeApi(head=1009, rows=_dataset())
    worker = _worker(api, env)
    stats = worker.run_once()
    assert stats.target_block == 1007  # head − N, N = 2
    assert max(to for _, to, _ in api.calls) <= 1007
    bronze = read_bronze(env["bronze"])
    assert max(r["block_number"] for r in bronze) <= 1007
    assert worker.store.committed_through() == 1007
    assert worker.run_once().ranges == 0, "hết việc tới target ⇒ không claim thêm"


def test_every_dedup_key_lands_in_bronze_across_pages(env) -> None:
    api = FakeApi(head=1010, rows=_dataset())
    stats = _worker(api, env).run_once()  # target 1008
    expected = {(r["tx_hash"], r["log_index"]) for r in _dataset() if r["block_number"] <= 1008}
    bronze = read_bronze(env["bronze"])
    assert _keys(bronze) == expected
    assert len(bronze) == len(expected), "cursor khóa tổng: không trùng trong cùng một lượt"
    assert stats.bronze_rows == len(expected)
    assert stats.pages > stats.ranges, "block dày > page_limit phải qua nhiều trang"


def test_raw_zone_keeps_one_file_per_page_and_rerun_overwrites(env) -> None:
    api = FakeApi(head=1009, rows=_dataset())
    worker = _worker(api, env)
    stats = worker.run_once()
    per_range = {
        (from_block, entry["to_block"]): env["raw"].list_pages(from_block, entry["to_block"])
        for from_block, entry in worker.store.ranges.items()
    }
    assert sum(len(files) for files in per_range.values()) == stats.pages
    (from_block, to_block), files = next(iter(per_range.items()))
    first = env["raw"].read_page(files[0])
    assert first["schema_version"] == "v3" and "transfers" in first, "raw = response gốc"
    # fetch lại cùng trang ghi đè cùng đường dẫn — không sinh file thừa
    env["raw"].save_page(first, from_block, to_block, 0)
    assert env["raw"].list_pages(from_block, to_block) == files


def test_crash_before_complete_replays_range_and_loses_nothing(env) -> None:
    clock = {"t": 1000.0}
    store = InMemoryRangeStore(START, 4, lease_seconds=60, clock=lambda: clock["t"])
    api = FakeApi(head=1009, rows=_dataset())
    real_complete = store.complete
    calls = {"n": 0}

    def flaky_complete(claimed, rows, pages):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("kill -9 sau khi ghi bronze, trước complete")
        real_complete(claimed, rows, pages)

    store.complete = flaky_complete
    with pytest.raises(RuntimeError):
        _worker(api, env, store=store).run_once()
    clock["t"] += 120  # lease hết hạn
    _worker(api, env, store=store).run_once()
    bronze = read_bronze(env["bronze"])
    expected = {(r["tx_hash"], r["log_index"]) for r in _dataset() if r["block_number"] <= 1007}
    assert _keys(bronze) == expected, "không mất row nào"
    assert len(bronze) > len(expected), "dải làm lại ⇒ bronze có thể trùng (silver dedup)"
    assert store.committed_through() == 1007


def test_api_drop_mid_range_writes_no_partial_then_recovers(env) -> None:
    clock = {"t": 0.0}
    store = InMemoryRangeStore(START, 8, lease_seconds=60, clock=lambda: clock["t"])
    api = FakeApi(head=1009, rows=_dataset(), fail_on_call=2)
    with pytest.raises(ConnectionError):
        _worker(api, env, store=store).run_once()
    assert store.committed_through() is None
    clock["t"] += 120
    _worker(api, env, store=store).run_once()
    assert store.committed_through() == 1007


def test_contract_creation_goes_to_bronze_with_own_reason(env) -> None:
    rows = _dataset() + [_raw(900, 1002, to_address=None)]
    api = FakeApi(head=1009, rows=rows)
    stats = _worker(api, env).run_once()
    bronze = read_bronze(env["bronze"])
    created = [r for r in bronze if r["to_address"] is None]
    assert len(created) == 1 and created[0]["tx_hash"] == "0x" + f"{900:064x}"
    assert stats.contract_creation == 1 and stats.rejected == 0
    text = generate_latest(env["metrics"].registry).decode()
    assert 'sm_ingest_rejected_total{reason="contract_creation"} 1.0' in text


def test_invalid_record_dropped_and_counted_by_reason(env) -> None:
    rows = _dataset() + [_raw(901, 1002, amount_raw="not-a-number")]
    api = FakeApi(head=1009, rows=rows)
    stats = _worker(api, env).run_once()
    bronze = read_bronze(env["bronze"])
    assert "0x" + f"{901:064x}" not in {r["tx_hash"] for r in bronze}
    assert stats.rejected == 1
    text = generate_latest(env["metrics"].registry).decode()
    assert 'sm_ingest_rejected_total{reason="invalid"} 1.0' in text


def test_api_calls_depend_on_ranges_not_on_addresses(env) -> None:
    few = FakeApi(head=1009, rows=[_raw(s, START + s % 10) for s in range(10)])
    many = FakeApi(head=1009, rows=[_raw(s, START + s % 10) for s in range(10)])
    # 10 vs 10 dòng nhưng địa chỉ from khác biệt nhiều: số lần gọi như nhau (theo khoảng block)
    many.rows = [dict(r, from_address="0x" + f"{i + 1:040x}") for i, r in enumerate(many.rows)]
    _worker(few, env).run_once()
    other_env = {**env, "bronze": env["bronze"] + "2", "raw": RawZone(str(env["raw"].root) + "2")}
    _worker(many, other_env).run_once()
    assert [c[:2] for c in few.calls] == [c[:2] for c in many.calls]


def test_metrics_backlog_zero_when_caught_up(env) -> None:
    api = FakeApi(head=1009, rows=_dataset())
    _worker(api, env).run_once()
    text = generate_latest(env["metrics"].registry).decode()
    assert "sm_ingest_backlog_blocks 0.0" in text
    assert "sm_ingest_committed_block 1007.0" in text
    assert "sm_ingest_head_block 1009.0" in text
