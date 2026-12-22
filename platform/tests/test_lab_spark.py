"""Test cho kịch bản ``scale_spark`` và bộ sinh tải giả của ``smplatform.lab``."""

from __future__ import annotations

import json
import random
from typing import Any

import pytest
from test_lab import FakeClock, _pod
from test_lab_more import _env, _Kafka, _run

from smplatform.core.transfer import parse_transfer
from smplatform.lab import loadgen
from smplatform.lab.flows import (
    BRONZE_ROWS_QUERY,
    NEW_TX_QUERY,
    SILVER_BATCHES_QUERY,
    run_scale_spark,
)
from smplatform.lab.loadgen import (
    STREAM_APP,
    build_synthetic_payload,
    produce_synthetic,
    stream_executors,
)
from smplatform.lab.runner import PrecheckError, StopRequested
from smplatform.lab.scenarios import SCENARIO_FUNCS


def _exec_pod(
    name: str,
    *,
    app: str = STREAM_APP,
    phase: str = "Running",
    terminating: bool = False,
) -> dict[str, Any]:
    pod = _pod(
        name,
        terminating=terminating,
        labels={"sparkoperator.k8s.io/app-name": app, "spark-role": "executor"},
    )
    pod["status"]["phase"] = phase
    return pod


class _FakeProducer:
    def __init__(self, *, fail_buffer_once: bool = False, flush_remaining: int = 0) -> None:
        self.fail_buffer_once = fail_buffer_once
        self.flush_remaining = flush_remaining
        self.sent: list[tuple[str, bytes, bytes]] = []
        self.polls = 0
        self.flushed = 0
        self.purged = 0
        self._raised = False

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any) -> None:
        if self.fail_buffer_once and not self._raised:
            self._raised = True
            raise BufferError("local queue full")
        self.sent.append((topic, key, value))
        on_delivery(None, object())

    def poll(self, _timeout: float) -> int:
        self.polls += 1
        return 0

    def flush(self, _timeout: float) -> int:
        self.flushed += 1
        return self.flush_remaining

    def purge(self) -> None:
        self.purged += 1


class _SparkKafka(_Kafka):
    def open_producer(self) -> _FakeProducer:
        return _FakeProducer()


def test_build_synthetic_payload() -> None:
    rng = random.Random(42)
    as_of = 1_790_000_000
    hashes: set[str] = set()
    for _ in range(1000):
        payload = build_synthetic_payload(rng, as_of)
        tx = parse_transfer(json.dumps(payload))
        assert tx.source == "synthetic"
        assert as_of - 600 <= tx.block_time <= as_of
        assert tx.value_usd < 1_000_000
        hashes.add(tx.tx_hash)
    assert len(hashes) == 1000


def test_produce_synthetic_buffer_retry_and_stop() -> None:
    p1 = _FakeProducer(fail_buffer_once=True)
    progress: list[int] = []
    acked = produce_synthetic(
        p1,
        "transfers.v1",
        20_000,
        1_790_000_000,
        rng=random.Random(1),
        check_stop=lambda: None,
        on_progress=progress.append,
    )
    assert acked == 20_000
    assert len(p1.sent) == 20_000
    assert p1.polls >= 1 and p1.flushed == 1
    assert progress == [10_000, 20_000]

    p2 = _FakeProducer()
    calls = {"n": 0}

    def stop_on_second() -> None:
        calls["n"] += 1
        if calls["n"] >= 2:
            raise StopRequested("stop")

    with pytest.raises(StopRequested):
        produce_synthetic(
            p2,
            "transfers.v1",
            30_000,
            1_790_000_000,
            rng=random.Random(2),
            check_stop=stop_on_second,
        )
    assert len(p2.sent) == 10_000

    p3 = _FakeProducer(flush_remaining=5)
    flush_calls = {"n": 0}

    def stop_in_flush() -> None:
        flush_calls["n"] += 1
        if flush_calls["n"] >= 2:
            raise StopRequested("stop")

    with pytest.raises(StopRequested):
        produce_synthetic(
            p3,
            "transfers.v1",
            10,
            1_790_000_000,
            rng=random.Random(3),
            check_stop=stop_in_flush,
        )
    assert p3.flushed == 1


def _spark_env(
    monkeypatch: pytest.MonkeyPatch,
    clients_ref: dict[str, Any],
) -> tuple[FakeClock, Any, Any, Any]:
    monkeypatch.setattr(loadgen, "LOAD_RECORDS", 500)

    def tiny_produce(
        _producer: Any,
        _topic: str,
        total: int,
        _as_of: int,
        *,
        rng: Any,
        check_stop: Any,
        on_progress: Any = None,
    ) -> int:
        clients_ref["loaded"] = True
        if on_progress is not None:
            on_progress(total)
        return total

    scenarios = {
        **SCENARIO_FUNCS,
        "scale_spark": lambda ctx, cl: run_scale_spark(ctx, cl, produce=tiny_produce),
    }
    clock, clients, runner, client = _env(scenarios=scenarios, kafka=_SparkKafka())
    clients.prom.values[BRONZE_ROWS_QUERY] = 1000.0
    clients.prom.values[SILVER_BATCHES_QUERY] = 1000.0
    clients.prom.values[NEW_TX_QUERY] = 100.0
    clients_ref["clients"] = clients
    clients.k8s.pods.append(_exec_pod("smart-money-stream-exec-1"))
    return clock, clients, runner, client


def _poll_ticks(clock: FakeClock, ref: dict[str, Any], on_tick: Any) -> None:
    """Gọi on_tick(n) sau mỗi 5 giây kể từ lúc bơm tải xong (ctx.sleep chia nhịp 1 giây)."""
    state: dict[str, Any] = {"n": 0, "base": None}

    def drive(c: FakeClock) -> None:
        if not ref.get("loaded"):
            return
        if state["base"] is None:
            state["base"] = c.mono - 1.0
        if (c.mono - state["base"]) % 5.0 == 0:
            state["n"] += 1
            on_tick(state["n"])

    clock.on_sleep = drive


def test_scale_spark_pass(monkeypatch: pytest.MonkeyPatch) -> None:
    ref: dict[str, Any] = {}
    clock, clients, runner, client = _spark_env(monkeypatch, ref)

    def on_tick(n: int) -> None:
        if n == 2:
            clients.k8s.pods.extend(_exec_pod(f"smart-money-stream-exec-{i}") for i in (2, 3))
            clients.prom.values[BRONZE_ROWS_QUERY] = 1200.0
        elif n == 4:
            clients.prom.values[BRONZE_ROWS_QUERY] = 1500.0
        elif n == 5:
            clients.prom.values[SILVER_BATCHES_QUERY] = 1500.0

    _poll_ticks(clock, ref, on_tick)
    doc = _run(client, runner, "scale_spark")
    assert doc["status"] == "passed"
    assert doc["series_name"] == "Còn phải xử lý" and len(doc["series"]) >= 4
    facts = {f["label"]: f["value"] for f in doc["facts"]}
    assert facts["Giao dịch giả"] == "500"
    assert facts["Executor lúc đầu"] == "1"
    assert facts["Executor cao nhất"] == "3"
    assert facts["Executor lúc kết thúc"] == "3"
    assert "Lag cao nhất" not in facts
    assert facts["Thời gian xử lý hết"] != "-" and facts["Tốc độ xử lý"] != "-"


def test_scale_spark_fail_no_scale_up(monkeypatch: pytest.MonkeyPatch) -> None:
    ref: dict[str, Any] = {}
    _clock, _clients, runner, client = _spark_env(monkeypatch, ref)
    doc = _run(client, runner, "scale_spark")
    assert doc["status"] == "failed"
    scale_step = next(s for s in doc["steps"] if s["id"] == "scale_up")
    assert scale_step["status"] == "failed"
    assert "600 giây" in doc["result"]
    facts = {f["label"]: f["value"] for f in doc["facts"]}
    assert facts["Giao dịch giả"] == "500" and facts["Executor lúc đầu"] == "1"
    assert facts["Thời gian xử lý hết"] == "-" and facts["Tốc độ xử lý"] == "-"


def test_scale_spark_fail_silver_leak_none_and_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    # Silver leak >= 1%
    ref1: dict[str, Any] = {}
    clock1, clients1, runner1, client1 = _spark_env(monkeypatch, ref1)

    def tick_leak(n: int) -> None:
        if n == 1:
            clients1.k8s.pods.append(_exec_pod("smart-money-stream-exec-2"))
        elif n == 2:
            clients1.prom.values[BRONZE_ROWS_QUERY] = 1500.0
            clients1.prom.values[SILVER_BATCHES_QUERY] = 1500.0
            clients1.prom.values[NEW_TX_QUERY] = 105.0

    _poll_ticks(clock1, ref1, tick_leak)
    doc1 = _run(client1, runner1, "scale_spark")
    assert doc1["status"] == "failed"
    assert next(s for s in doc1["steps"] if s["id"] == "drain")["status"] == "failed"
    assert "lọt vào silver" in doc1["result"]

    # new_tx_1 is None -> fail
    ref2: dict[str, Any] = {}
    clock2, clients2, runner2, client2 = _spark_env(monkeypatch, ref2)

    def tick_none(n: int) -> None:
        if n == 1:
            clients2.k8s.pods.append(_exec_pod("smart-money-stream-exec-2"))
        elif n == 2:
            clients2.prom.values[BRONZE_ROWS_QUERY] = 1500.0
            clients2.prom.values[SILVER_BATCHES_QUERY] = 1500.0
            clients2.prom.values[NEW_TX_QUERY] = None

    _poll_ticks(clock2, ref2, tick_none)
    doc2 = _run(client2, runner2, "scale_spark")
    assert doc2["status"] == "failed"
    assert "pipeline_new_transactions_total" in doc2["result"]

    # Counter reset (bronze_now < bronze_0) -> fail
    ref3: dict[str, Any] = {}
    clock3, clients3, runner3, client3 = _spark_env(monkeypatch, ref3)
    _poll_ticks(clock3, ref3, lambda _n: clients3.prom.values.update({BRONZE_ROWS_QUERY: 500.0}))
    doc3 = _run(client3, runner3, "scale_spark")
    assert doc3["status"] == "failed"
    assert next(s for s in doc3["steps"] if s["id"] == "scale_up")["status"] == "failed"
    assert "bộ đếm bị reset" in doc3["result"]


def test_stream_executors_and_precheck() -> None:
    pods = [
        _exec_pod("exec-run-1"),
        _exec_pod("exec-run-2"),
        _exec_pod("exec-done", phase="Succeeded"),
        _exec_pod("exec-fail", phase="Failed"),
        _exec_pod("exec-term", terminating=True),
        _exec_pod("other-app", app="smart-money-batch"),
        _pod(
            "smart-money-stream-driver",
            labels={"sparkoperator.k8s.io/app-name": STREAM_APP, "spark-role": "driver"},
        ),
    ]
    assert stream_executors(pods) == 2

    _clock, clients, runner, _client = _env()
    with pytest.raises(PrecheckError, match="chưa có executor"):
        runner.precheck("scale_spark")

    clients.k8s.pods.extend(_exec_pod(f"smart-money-stream-exec-{i}") for i in range(4))
    with pytest.raises(PrecheckError, match="4 executor"):
        runner.precheck("scale_spark")
