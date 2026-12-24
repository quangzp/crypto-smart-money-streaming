from __future__ import annotations

import datetime as dt
import json
import time
from types import SimpleNamespace
from typing import Any

import pytest
from conftest import BINANCE_HOT, COINBASE, RETAIL, WINTERMUTE

from smplatform.core.flows import CEX_DEPOSIT, DEPOSIT_TAG
from smplatform.core.labels import Label
from smplatform.core.transfer import InvalidTransferError
from smplatform.infra.config import load_registry
from smplatform.notification.alert_consumer import (
    AlertConsumer,
    DepositLabels,
    Metrics,
    RedisError,
    Seen,
    find_alert,
    pin_offsets,
)
from smplatform.processing.streaming import fast_alerts

TX = "0x" + "a" * 64
TS = 1_790_000_000


def _raw(**over: Any) -> bytes:
    base: dict[str, Any] = {
        "schema_version": "v1",
        "tx_hash": TX,
        "log_index": 0,
        "block_number": 100,
        "block_time": TS,
        "from_address": WINTERMUTE,
        "to_address": BINANCE_HOT,
        "token_symbol": "ETH",
        "token_address": None,
        "amount": "1000.5",
        "amount_raw": "1000500000000000000000",
        "price_usd": 2000.0,
        "value_usd": 2_001_000.0,
        "source": "rpc",
    }
    base.update(over)
    return json.dumps(base).encode()


class FakeMsg:
    def __init__(self, value: bytes, offset: int = 0) -> None:
        self._value, self._offset = value, offset

    def error(self) -> None:
        return None

    def value(self) -> bytes:
        return self._value

    def topic(self) -> str:
        return "transfers.v1"

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self._offset

    def timestamp(self) -> tuple[int, int]:
        return (1, int(time.time() * 1000))


class FakeConsumer:
    def __init__(self, log_calls: list[str] | None = None) -> None:
        self.stored: list[int] = []
        self.calls = log_calls

    def store_offsets(self, *, message: FakeMsg) -> None:
        if self.calls is not None:
            self.calls.append("store_offsets")
        self.stored.append(message.offset())


class FakeProducer:
    def __init__(
        self,
        *,
        err: str | None = None,
        flush_remaining: int = 0,
        log_calls: list[str] | None = None,
    ) -> None:
        self.err = err
        self.flush_remaining = flush_remaining
        self.calls = log_calls
        self.sent: list[tuple[str, bytes, bytes, list[tuple[str, bytes]]]] = []

    def produce(
        self,
        topic: str,
        *,
        key: bytes,
        value: bytes,
        headers: list[tuple[str, bytes]],
        on_delivery: Any,
    ) -> None:
        if self.calls is not None:
            self.calls.append("produce")
        self.sent.append((topic, key, value, headers))
        on_delivery(self.err, None)

    def flush(self, _timeout: float) -> int:
        if self.calls is not None:
            self.calls.append("flush")
        return self.flush_remaining


class FakeRedis:
    def __init__(self, *, broken: bool = False, log_calls: list[str] | None = None) -> None:
        self.keys: dict[str, str] = {}
        self.broken = broken
        self.calls = log_calls

    def exists(self, key: str) -> int:
        if self.broken:
            raise RedisError("redis down")
        return int(key in self.keys)

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        if self.calls is not None:
            self.calls.append("mark")
        if self.broken:
            raise RedisError("redis down")
        self.keys[key] = value


def test_find_alert_rules_and_validation(labels) -> None:
    row = find_alert(_raw(), labels)
    assert row is not None and row["from_entity"] == "Wintermute"
    assert row["to_entity"] == "Binance" and isinstance(row["amount_d"], float)

    assert find_alert(json.dumps({"value_usd": 999_999.0}).encode(), labels) is None
    same_ent = labels.with_labels([Label(RETAIL, "Wintermute", CEX_DEPOSIT)])
    assert find_alert(_raw(to_address=RETAIL), same_ent) is None
    assert find_alert(_raw(to_address=None), labels) is None

    for bad in (b"not json", b"[1]", b'{"tx_hash": "0x1"}', b'{"value_usd": "abc"}'):
        with pytest.raises(InvalidTransferError):
            find_alert(bad, labels)


def test_deposit_labels_and_refresh_failure() -> None:
    fund = load_registry().addresses_of("Wintermute")[0]
    dep = "0x" + "d1" * 20
    responses: list[Any] = [[Label(dep, "Binance", CEX_DEPOSIT, DEPOSIT_TAG)], RuntimeError("s3")]

    def load() -> list[Label]:
        item = responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    dl = DepositLabels(load)
    assert find_alert(_raw(from_address=fund, to_address=dep), dl.registry) is None
    assert dl.refresh() is True
    prev = dl.registry
    alert = find_alert(_raw(from_address=fund, to_address=dep), dl.registry)
    assert alert is not None and alert["to_entity"] == "Binance"
    assert dl.refresh() is False and dl.registry is prev


def test_handle_matches_fast_alerts_order_and_dedup(
    monkeypatch: pytest.MonkeyPatch, labels
) -> None:
    fixed = dt.datetime(2026, 12, 23, 12, 0, 0, tzinfo=dt.UTC)

    class _FakeDt(dt.datetime):
        @classmethod
        def now(cls, tz: Any = None) -> dt.datetime:
            return fixed

    monkeypatch.setattr("smplatform.notification.alert_consumer.datetime", _FakeDt)
    calls: list[str] = []
    dl = DepositLabels(lambda: [])
    dl.registry = labels
    consumer = FakeConsumer(calls)
    producer = FakeProducer(log_calls=calls)
    redis = FakeRedis(log_calls=calls)
    ac = AlertConsumer(consumer, producer, dl, Seen(redis), Metrics())

    ac.handle(FakeMsg(_raw(), offset=7))
    expected_row = find_alert(_raw(), labels)
    assert expected_row is not None
    assert calls == ["produce", "flush", "mark", "store_offsets"]
    topic, key, val, headers = producer.sent[0]
    assert topic == "alerts.v1" and headers == [("producer", b"alert-consumer")]
    assert (key.decode(), val.decode()) == fast_alerts.kafka_records([expected_row], fixed)[0]

    ac.handle(FakeMsg(_raw(), offset=8))
    assert len(producer.sent) == 1 and consumer.stored == [7, 8]


def test_handle_delivery_failure_redis_error_and_invalid(labels) -> None:
    dl = DepositLabels(lambda: [])
    dl.registry = labels
    assert Seen(None).is_new("x") is True
    Seen(None).mark("x")

    for kwargs in ({"err": "broker down"}, {"flush_remaining": 1}):
        c, p, r = FakeConsumer(), FakeProducer(**kwargs), FakeRedis()
        ac = AlertConsumer(c, p, dl, Seen(r), Metrics())
        with pytest.raises(RuntimeError):
            ac.handle(FakeMsg(_raw(), offset=1))
        assert c.stored == [] and r.keys == {}

    c2, p2, r2 = FakeConsumer(), FakeProducer(), FakeRedis(broken=True)
    ac2 = AlertConsumer(c2, p2, dl, Seen(r2), Metrics())
    ac2.handle(FakeMsg(_raw(), offset=2))
    ac2.handle(FakeMsg(b"bad json", offset=3))
    assert len(p2.sent) == 1 and c2.stored == [2, 3]


def test_pin_offsets_commits_end_only_for_partitions_without_offset() -> None:
    parts = [SimpleNamespace(partition=0, offset=42), SimpleNamespace(partition=1, offset=-1001)]
    committed: list[tuple[int, int]] = []

    class _Consumer:
        def committed(self, tps: list[Any], timeout: float) -> list[Any]:
            return tps

        def get_watermark_offsets(self, tp: Any, timeout: float) -> tuple[int, int]:
            return (0, 900 + tp.partition)

        def commit(self, *, offsets: list[Any], asynchronous: bool) -> None:
            assert asynchronous is False
            committed.extend((tp.partition, tp.offset) for tp in offsets)

    pin_offsets(_Consumer(), parts)
    assert committed == [(1, 901)]
    pin_offsets(_Consumer(), parts[:1])
    assert committed == [(1, 901)]


def test_demo_rule_and_publish(labels) -> None:
    demo_raw = _raw(from_address=RETAIL, value_usd=600_000.0)
    demo = find_alert(demo_raw, labels, demo_min_usd=500_000)
    assert demo is not None and demo["rule"] == "any_to_exchange"
    assert demo["from_entity"] == "" and demo["to_entity"] == "Binance"

    assert find_alert(demo_raw, labels) is None
    for over in (
        {"source": "lab"},
        {"source": "synthetic"},
        {"value_usd": 499_999.0},
        {"from_address": COINBASE},
    ):
        params: dict[str, Any] = {"from_address": RETAIL, "value_usd": 600_000.0, **over}
        assert find_alert(_raw(**params), labels, demo_min_usd=500_000) is None

    whale = find_alert(_raw(), labels, demo_min_usd=500_000)
    assert whale is not None and whale["rule"] == "fund_to_exchange"

    dl = DepositLabels(lambda: [])
    dl.registry = labels
    producer = FakeProducer()
    ac = AlertConsumer(FakeConsumer(), producer, dl, Seen(FakeRedis()), Metrics())
    ac._publish(FakeMsg(demo_raw), demo)
    event = json.loads(producer.sent[0][2])
    assert event["rule_version"] == "v1-demo-any_to_exchange"
    assert event["source_mode"] == "live"
