"""Test cho dịch vụ điều khiển demo ``smplatform.lab`` dùng client giả (không sleep thật)."""

from __future__ import annotations

import datetime as dt
import json
import threading
from dataclasses import dataclass
from typing import Any

from fastapi.testclient import TestClient

from smplatform.infra.config import load_registry
from smplatform.lab.app import create_app
from smplatform.lab.clients import Clients
from smplatform.lab.helpers import poll_alerts
from smplatform.lab.runner import LabRunner, ScenarioOutcome


class FakeClock:
    def __init__(self, wall: float = 1_790_000_000.0) -> None:
        self.wall = wall
        self.mono = 0.0
        self.on_sleep: Any = None

    def now(self) -> float:
        return self.wall

    def monotonic(self) -> float:
        return self.mono

    def sleep(self, dt_s: float) -> None:
        self.wall += dt_s
        self.mono += dt_s
        if self.on_sleep is not None:
            self.on_sleep(self)


def _pod(
    name: str,
    app_name: str = "",
    *,
    ready: bool = True,
    terminating: bool = False,
    uid: str = "uid-1",
    labels: dict[str, str] | None = None,
) -> dict[str, Any]:
    lbl = dict(labels or {})
    if app_name:
        lbl.setdefault("app.kubernetes.io/name", app_name)
    meta: dict[str, Any] = {"name": name, "uid": uid, "labels": lbl}
    if terminating:
        meta["deletionTimestamp"] = "2026-12-21T00:00:00Z"
    cond = {"type": "Ready", "status": "True" if ready else "False"}
    return {"metadata": meta, "status": {"phase": "Running", "conditions": [cond]}}


def _healthy_pods() -> list[dict[str, Any]]:
    pods = [
        _pod("simulator-0", "simulator"),
        _pod("poller-0", "poller"),
        _pod("poller-1", "poller"),
        *(_pod(f"kafka-controller-{i}", "kafka", uid=f"k-{i}") for i in range(3)),
        _pod(
            "smart-money-stream-driver",
            labels={"sparkoperator.k8s.io/app-name": "smart-money-stream", "spark-role": "driver"},
        ),
        _pod("smart-money-pipeline-abc-exec-1"),
        *(_pod(f"minio-{i}", "minio") for i in range(4)),
        _pod("minio-console-0", "minio", ready=False),
        *(_pod(f"cassandra-{i}", "cassandra") for i in range(3)),
        *(_pod(f"redis-node-{i}", "redis") for i in range(3)),
        _pod("metrics-api-0", "metrics-api"),
    ]
    return pods


class FakeK8s:
    def __init__(self) -> None:
        self.pods = _healthy_pods()
        self.hpa: tuple[int | None, int | None] = (2, 2)
        self.deleted: list[str] = []
        self.fail_pods = False
        self.fail_hpa = False
        self.on_get_pod: Any = None

    def list_pods(self) -> list[dict[str, Any]]:
        if self.fail_pods:
            raise ConnectionError("k8s down")
        return list(self.pods)

    def get_pod(self, name: str) -> dict[str, Any] | None:
        if self.on_get_pod is not None:
            self.on_get_pod(name, self)
        for p in self.pods:
            if p["metadata"]["name"] == name:
                return p
        return None

    def delete_pod(self, name: str) -> None:
        self.deleted.append(name)
        for p in self.pods:
            if p["metadata"]["name"] == name:
                p["metadata"]["uid"] = p["metadata"]["uid"] + "-new"
                p["status"]["conditions"] = [{"type": "Ready", "status": "True"}]

    def get_hpa(self, _name: str = "keda-hpa-poller") -> tuple[int | None, int | None]:
        if self.fail_hpa:
            raise ConnectionError("hpa error")
        return self.hpa


class FakeProxy:
    def __init__(self) -> None:
        self.faults_cfg: dict[str, Any] = {}
        self.reset_calls = 0
        self.stats_data: dict[str, int] = {"error_500": 4}
        self.fail_faults = False
        self.fail_reset = False

    def faults(self) -> dict[str, Any]:
        if self.fail_faults:
            raise ConnectionError("proxy down")
        return dict(self.faults_cfg)

    def set_faults(self, cfg: dict[str, Any]) -> dict[str, Any]:
        self.faults_cfg = dict(cfg)
        return dict(self.faults_cfg)

    def reset(self) -> dict[str, Any]:
        self.reset_calls += 1
        if self.fail_reset:
            raise RuntimeError("proxy reset lỗi")
        self.faults_cfg = {}
        return {}

    def stats(self) -> dict[str, Any]:
        return dict(self.stats_data)


class FakeProm:
    def __init__(self) -> None:
        self.values: dict[str, float | None] = {
            'max(poller_lag_blocks{namespace="smart-money"})': 0.0,
            "sum(pipeline_new_transactions_total)": 100.0,
            'sum(stream_input_rows_total{query="silver_gold"})': 1000.0,
            'sum(stream_kafka_lag_offsets{query="bronze"})': 0.0,
        }
        self.fail = False

    def query_scalar(self, query: str) -> float | None:
        if self.fail:
            raise ConnectionError("prom down")
        return self.values.get(query)


class FakeMetricsApi:
    def __init__(self, as_of: int = 1_789_999_999, price: float = 3000.0) -> None:
        self.as_of = as_of
        self.price = price
        self.daily: dict[str, list[tuple[int, float]]] = {
            "exchange_inflow": [(1_789_948_800, 120.5)],
            "exchange_outflow": [(1_789_948_800, 95.0)],
            "fund_to_exchange": [(1_789_948_800, 40.0)],
        }
        self.on_health: Any = None

    def health(self) -> dict[str, Any]:
        if self.on_health is not None:
            return self.on_health()
        return {"status": "ok", "as_of": self.as_of}

    def overview(self) -> dict[str, Any]:
        return {"price_usd": self.price}

    def daily_metric(self, metric_id: str) -> list[tuple[int, float]]:
        return list(self.daily[metric_id])


@dataclass
class FakeMsg:
    _value: bytes
    _partition: int = 0
    _offset: int = 0
    _headers: list[tuple[str, bytes]] | None = None

    def error(self) -> None:
        return None

    def value(self) -> bytes:
        return self._value

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def headers(self) -> list[tuple[str, bytes]] | None:
        return self._headers


class FakeKafka:
    def __init__(self, *, auto_alert: bool = True, drop_drill_id: bool = False) -> None:
        self.auto_alert = auto_alert
        self.drop_drill_id = drop_drill_id
        self.offsets: dict[str, dict[int, int]] = {
            "alerts.v1": {0: 10},
            "transfers.v1": {0: 100},
            "transfers.v1.dlq": {0: 5},
            "infra.drill.v1": {0: 0, 1: 0, 2: 0},
        }
        self.topics: dict[str, dict[int, list[bytes]]] = {
            "alerts.v1": {0: []},
            "infra.drill.v1": {0: [], 1: [], 2: []},
        }
        self.isrs = {0: [0, 1, 2], 1: [0, 1, 2], 2: [0, 1, 2]}
        self.produced: list[tuple[str, str, str]] = []

    def topic_metadata(self, topic: str) -> dict[int, dict[str, Any]]:
        return {
            pid: {
                "leader": (pid + 1) % 3,
                "leader_host": f"kafka-controller-{(pid + 1) % 3}.headless",
                "replicas": [0, 1, 2],
                "isrs": list(self.isrs[pid]),
            }
            for pid in (0, 1, 2)
        }

    def end_offsets(self, topic: str) -> dict[int, int]:
        return dict(self.offsets[topic])

    def produce_one(self, topic: str, key: str, value: str) -> None:
        self.produced.append((topic, key, value))
        self.offsets[topic][0] += 1
        if topic == "transfers.v1" and self.auto_alert:
            tx = json.loads(value)
            ev = {
                "tx_hash": tx["tx_hash"],
                "detected_at": "2026-09-20T00:00:05+00:00",
                "severity": "CRITICAL",
                "from_entity": "Wintermute",
                "to_entity": "Binance",
                "source_mode": "replay",
                "dataset_id": "lab-stream",
            }
            self.topics["alerts.v1"][0].append(json.dumps(ev).encode())
            self.offsets["alerts.v1"][0] += 1

    def open_producer(self) -> Any:
        kafka = self

        class _Producer:
            def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any) -> None:
                pid = int(key.decode()) % 3
                kafka.topics[topic][pid].append(value)
                kafka.offsets[topic][pid] += 1
                on_delivery(None, FakeMsg(value, pid, kafka.offsets[topic][pid] - 1))

            def poll(self, _timeout: float) -> int:
                return 0

            def flush(self, _timeout: float) -> int:
                return 0

        return _Producer()

    def open_consumer(self, topic: str, offsets: dict[int, int]) -> Any:
        msgs: list[FakeMsg] = []
        for pid, start in offsets.items():
            items = self.topics.get(topic, {}).get(pid, [])
            base = self.offsets[topic][pid] - len(items)
            for idx, val in enumerate(items):
                off = base + idx
                if off >= start:
                    msgs.append(FakeMsg(val, pid, off))
        if topic == "infra.drill.v1" and self.drop_drill_id and msgs:
            msgs.pop(0)

        class _Consumer:
            def __init__(self) -> None:
                self._i = 0

            def poll(self, _timeout: float) -> FakeMsg | None:
                if self._i >= len(msgs):
                    return None
                m = msgs[self._i]
                self._i += 1
                return m

            def close(self) -> None:
                pass

        return _Consumer()


class FakeRedis:
    def __init__(self) -> None:
        self.cursors: dict[str, int] = {"0xaaa": 20_000, "0xbbb": 15_000}
        self.runs: list[str] = []

    def rewind_cursors(self, blocks: int) -> int:
        for k, v in list(self.cursors.items()):
            self.cursors[k] = max(0, v - blocks)
        return len(self.cursors)

    def push_run(self, run_json: str, limit: int = 50) -> None:
        self.runs.insert(0, run_json)
        del self.runs[limit:]

    def list_runs(self, limit: int = 20) -> list[str]:
        return list(self.runs[:limit])


def _env(
    *, auto_alert: bool = True, drop_drill_id: bool = False
) -> tuple[FakeClock, Clients, LabRunner, TestClient]:
    clock = FakeClock()
    clients = Clients(
        k8s=FakeK8s(),
        proxy=FakeProxy(),
        prom=FakeProm(),
        metrics_api=FakeMetricsApi(),
        kafka=FakeKafka(auto_alert=auto_alert, drop_drill_id=drop_drill_id),
        redis=FakeRedis(),
    )
    runner = LabRunner(clients, clock=clock.now, monotonic=clock.monotonic, sleep_fn=clock.sleep)
    app = create_app(runner, "secret-pw", clock=clock.now)
    client = TestClient(app, base_url="https://testserver")
    return clock, clients, runner, client


def _login(client: TestClient, pw: str = "secret-pw") -> Any:
    return client.post("/api/lab/login", json={"password": pw}, headers={"X-Lab-Request": "1"})


def test_auth_csrf_session_and_no_docs() -> None:
    clock, _c, _r, client = _env()
    assert client.get("/healthz").status_code == 200
    for path in ("/openapi.json", "/docs", "/redoc"):
        assert client.get(path).status_code == 404

    assert client.get("/api/lab/session").json() == {"authenticated": False}
    assert client.get("/api/lab/state").status_code == 401
    assert client.post("/api/lab/runs", json={"scenario": "whale_alert"}).status_code == 401

    assert client.post("/api/lab/login", json={"password": "secret-pw"}).status_code == 403
    bad = _login(client, "wrong")
    assert bad.status_code == 401 and bad.json()["detail"] == "Sai mật khẩu"

    ok = _login(client)
    assert ok.status_code == 204
    cookie = ok.headers["set-cookie"].lower()
    assert "httponly" in cookie and "secure" in cookie and "samesite=strict" in cookie
    assert "path=/api/lab" in cookie

    assert client.get("/api/lab/session").json() == {"authenticated": True}
    assert len(client.get("/api/lab/scenarios").json()) == 15
    assert client.post("/api/lab/runs", json={"scenario": "whale_alert"}).status_code == 403

    clock.sleep(8 * 3600 + 1)
    assert client.get("/api/lab/state").status_code == 401

    assert _login(client).status_code == 204
    assert client.post("/api/lab/logout", headers={"X-Lab-Request": "1"}).status_code == 204
    assert client.get("/api/lab/session").json() == {"authenticated": False}


def test_state_pods_cache_and_failure_resilience() -> None:
    clock, clients, _r, client = _env()
    _login(client)
    body = client.get("/api/lab/state").json()
    ids = [c["id"] for c in body["components"]]
    assert ids == ["simulator", "poller", "kafka", "spark", "minio", "cassandra", "redis", "api"]
    by_id = {c["id"]: c for c in body["components"]}
    assert by_id["minio"] == {
        "id": "minio",
        "name": "MinIO",
        "ready": 4,
        "total": 4,
        "status": "ok",
    }
    assert by_id["spark"] == {
        "id": "spark",
        "name": "Spark Streaming",
        "ready": 2,
        "total": 2,
        "status": "ok",
    }

    clients.prom.fail = True
    clients.k8s.fail_hpa = True
    assert client.get("/api/lab/state").json()["poller"]["lag"] == 0.0  # cached 1s
    clock.sleep(1.5)
    body2 = client.get("/api/lab/state").json()
    assert body2["poller"] == {"current": None, "desired": None, "lag": None}


def test_precheck_404_and_409() -> None:
    _clock, clients, _r, client = _env()
    _login(client)
    assert (
        client.post(
            "/api/lab/runs", json={"scenario": "nope"}, headers={"X-Lab-Request": "1"}
        ).status_code
        == 404
    )

    clients.k8s.pods[3]["status"]["conditions"] = [{"type": "Ready", "status": "False"}]
    assert (
        client.post(
            "/api/lab/runs", json={"scenario": "whale_alert"}, headers={"X-Lab-Request": "1"}
        ).status_code
        == 409
    )

    clients.k8s.pods = _healthy_pods()
    clients.proxy.fail_faults = True
    assert (
        client.post(
            "/api/lab/runs", json={"scenario": "whale_alert"}, headers={"X-Lab-Request": "1"}
        ).status_code
        == 409
    )

    clients.proxy.fail_faults = False
    clients.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 120.0
    assert (
        client.post(
            "/api/lab/runs", json={"scenario": "whale_alert"}, headers={"X-Lab-Request": "1"}
        ).status_code
        == 409
    )


def test_single_active_run_stop_triggers_cleanup() -> None:
    entered = threading.Event()
    clients = Clients(
        k8s=FakeK8s(),
        proxy=FakeProxy(),
        prom=FakeProm(),
        metrics_api=FakeMetricsApi(),
        kafka=FakeKafka(),
        redis=FakeRedis(),
    )

    def blocking_scenario(ctx, _c) -> ScenarioOutcome:
        with ctx.step("create"):
            entered.set()
            ctx.sleep(60.0)
        return ScenarioOutcome(passed=True, result="ok")

    runner = LabRunner(clients, scenarios={"whale_alert": blocking_scenario})
    client = TestClient(create_app(runner, "pw"), base_url="https://testserver")
    client.post("/api/lab/login", json={"password": "pw"}, headers={"X-Lab-Request": "1"})

    r1 = client.post(
        "/api/lab/runs", json={"scenario": "whale_alert"}, headers={"X-Lab-Request": "1"}
    )
    assert r1.status_code == 202 and entered.wait(2.0)
    run_id = r1.json()["id"]

    r2 = client.post(
        "/api/lab/runs", json={"scenario": "whale_alert"}, headers={"X-Lab-Request": "1"}
    )
    assert r2.status_code == 409

    stop = client.post(f"/api/lab/runs/{run_id}/stop", headers={"X-Lab-Request": "1"})
    assert stop.status_code == 202
    assert runner.wait_idle(2.0)

    final = client.get(f"/api/lab/runs/{run_id}").json()
    assert final["status"] == "stopped" and clients.proxy.reset_calls == 1
    assert client.get("/api/lab/runs?limit=20").json()[0]["series"] == []


def test_exception_and_cleanup_failure() -> None:
    clients = Clients(
        k8s=FakeK8s(),
        proxy=FakeProxy(),
        prom=FakeProm(),
        metrics_api=FakeMetricsApi(),
        kafka=FakeKafka(),
        redis=FakeRedis(),
    )

    def boom(_ctx, _c) -> ScenarioOutcome:
        raise ValueError("lỗi thử nghiệm")

    runner = LabRunner(clients, scenarios={"whale_alert": boom})
    client = TestClient(create_app(runner, "pw"), base_url="https://testserver")
    client.post("/api/lab/login", json={"password": "pw"}, headers={"X-Lab-Request": "1"})

    r = client.post(
        "/api/lab/runs", json={"scenario": "whale_alert"}, headers={"X-Lab-Request": "1"}
    )
    assert r.status_code == 202 and runner.wait_idle(2.0)
    doc = client.get(f"/api/lab/runs/{r.json()['id']}").json()
    assert doc["status"] == "failed" and "ValueError" in doc["result"]
    assert clients.proxy.reset_calls == 1

    clients.proxy.fail_reset = True
    r2 = client.post(
        "/api/lab/runs", json={"scenario": "whale_alert"}, headers={"X-Lab-Request": "1"}
    )
    assert runner.wait_idle(2.0)
    doc2 = client.get(f"/api/lab/runs/{r2.json()['id']}").json()
    assert doc2["status"] == "failed" and "Dọn dẹp" in doc2["result"]


def test_whale_alert_pass_and_fail_no_alert() -> None:
    clock, clients, runner, client = _env(auto_alert=True)
    _login(client)
    res = client.post(
        "/api/lab/runs", json={"scenario": "whale_alert"}, headers={"X-Lab-Request": "1"}
    )
    assert res.status_code == 202 and runner.wait_idle(2.0)
    doc = client.get(f"/api/lab/runs/{res.json()['id']}").json()
    assert doc["status"] == "passed"
    tx = json.loads(clients.kafka.produced[0][2])
    assert tx["source"] == "lab"
    assert tx["block_time"] <= min(clients.metrics_api.as_of, int(clock.now()))
    assert tx["from_address"] == load_registry().addresses_of("Wintermute")[0]
    detect = next(s for s in doc["steps"] if s["id"] == "detect")
    expected_ts = dt.datetime.fromisoformat("2026-09-20T00:00:05+00:00").timestamp()
    assert detect["finished_at"] == expected_ts

    _clock2, _c2, runner2, client2 = _env(auto_alert=False)
    _login(client2)
    res2 = client2.post(
        "/api/lab/runs", json={"scenario": "whale_alert"}, headers={"X-Lab-Request": "1"}
    )
    assert runner2.wait_idle(2.0)
    assert client2.get(f"/api/lab/runs/{res2.json()['id']}").json()["status"] == "failed"


def test_kafka_broker_pass_and_fail_missing_id() -> None:
    _clock, clients, runner, client = _env()
    _login(client)
    res = client.post(
        "/api/lab/runs", json={"scenario": "kafka_broker"}, headers={"X-Lab-Request": "1"}
    )
    assert res.status_code == 202 and runner.wait_idle(5.0)
    doc = client.get(f"/api/lab/runs/{res.json()['id']}").json()
    assert doc["status"] == "passed" and clients.k8s.deleted == ["kafka-controller-1"]
    assert doc["recovery_s"] is not None
    facts = {f["label"]: f["value"] for f in doc["facts"]}
    assert facts["Mất"] == "0" and facts["Đã xác nhận"] == "30.000"

    _c2, _cl2, runner2, client2 = _env(drop_drill_id=True)
    _login(client2)
    res2 = client2.post(
        "/api/lab/runs", json={"scenario": "kafka_broker"}, headers={"X-Lab-Request": "1"}
    )
    assert runner2.wait_idle(5.0)
    doc2 = client2.get(f"/api/lab/runs/{res2.json()['id']}").json()
    assert doc2["status"] == "failed"
    assert next(f["value"] for f in doc2["facts"] if f["label"] == "Mất") == "1"


def test_bad_source_pass_and_failures() -> None:
    # Nguồn đang phát dữ liệu mới -> dừng trước khi tiêm lỗi
    clock0, clients0, runner0, client0 = _env()
    _login(client0)
    checks = {"n": 0}

    def moving_health() -> dict[str, Any]:
        checks["n"] += 1
        return {"status": "ok", "as_of": clients0.metrics_api.as_of + checks["n"] * 12}

    clients0.metrics_api.on_health = moving_health
    r0 = client0.post(
        "/api/lab/runs", json={"scenario": "bad_source"}, headers={"X-Lab-Request": "1"}
    )
    assert runner0.wait_idle(2.0)
    d0 = client0.get(f"/api/lab/runs/{r0.json()['id']}").json()
    assert d0["status"] == "failed" and "phát dữ liệu mới" in d0["result"]
    assert clients0.proxy.faults_cfg == {}

    # Trường hợp thành công
    clock, clients, runner, client = _env()
    _login(client)
    step = {"n": 0}

    def drive(_c: FakeClock) -> None:
        if clients.proxy.faults_cfg:
            step["n"] += 1
            if step["n"] == 1:
                clients.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 50.0
                clients.kafka.offsets["transfers.v1"][0] += 40
                clients.kafka.offsets["transfers.v1.dlq"][0] += 3
            elif step["n"] == 2:
                clients.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 0.0
        elif step["n"] > 0:
            clients.prom.values['sum(stream_input_rows_total{query="silver_gold"})'] = 1040.0

    clock.on_sleep = drive
    res = client.post(
        "/api/lab/runs", json={"scenario": "bad_source"}, headers={"X-Lab-Request": "1"}
    )
    assert res.status_code == 202 and runner.wait_idle(2.0)
    doc = client.get(f"/api/lab/runs/{res.json()['id']}").json()
    assert doc["status"] == "passed" and clients.proxy.reset_calls >= 2

    # DLQ không tăng -> failed
    clock2, clients2, runner2, client2 = _env()
    _login(client2)
    n2 = {"n": 0}

    def drive_no_dlq(_c: FakeClock) -> None:
        if clients2.proxy.faults_cfg:
            n2["n"] += 1
            if n2["n"] == 1:
                clients2.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 50.0
                clients2.kafka.offsets["transfers.v1"][0] += 10
            elif n2["n"] == 2:
                clients2.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 0.0
        elif n2["n"] > 0:
            clients2.prom.values['sum(stream_input_rows_total{query="silver_gold"})'] = 1010.0

    clock2.on_sleep = drive_no_dlq
    r2 = client2.post(
        "/api/lab/runs", json={"scenario": "bad_source"}, headers={"X-Lab-Request": "1"}
    )
    assert runner2.wait_idle(2.0)
    assert client2.get(f"/api/lab/runs/{r2.json()['id']}").json()["status"] == "failed"

    # Số liệu dashboard đổi -> failed
    clock3, clients3, runner3, client3 = _env()
    _login(client3)
    n3 = {"n": 0}

    def drive_changed(_c: FakeClock) -> None:
        if clients3.proxy.faults_cfg:
            n3["n"] += 1
            if n3["n"] == 1:
                clients3.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 50.0
                clients3.kafka.offsets["transfers.v1"][0] += 10
                clients3.kafka.offsets["transfers.v1.dlq"][0] += 2
            elif n3["n"] == 2:
                clients3.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 0.0
                clients3.metrics_api.daily["exchange_inflow"] = [(1_789_948_800, 125.0)]
        elif n3["n"] > 0:
            clients3.prom.values['sum(stream_input_rows_total{query="silver_gold"})'] = 1010.0

    clock3.on_sleep = drive_changed
    r3 = client3.post(
        "/api/lab/runs", json={"scenario": "bad_source"}, headers={"X-Lab-Request": "1"}
    )
    assert runner3.wait_idle(2.0)
    assert client3.get(f"/api/lab/runs/{r3.json()['id']}").json()["status"] == "failed"


def test_scale_poller_pass_and_timeout_fail() -> None:
    clock, clients, runner, client = _env()
    _login(client)
    step = {"n": 0}

    def drive(_c: FakeClock) -> None:
        if clients.proxy.faults_cfg:
            step["n"] += 1
            if step["n"] == 1:
                clients.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 5000.0
            elif step["n"] == 3:
                clients.k8s.pods.extend(_pod(f"poller-{i}", "poller") for i in range(2, 6))
                clients.k8s.hpa = (6, 6)
        else:
            clients.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 0.0

    clock.on_sleep = drive
    res = client.post(
        "/api/lab/runs", json={"scenario": "scale_poller"}, headers={"X-Lab-Request": "1"}
    )
    assert res.status_code == 202 and runner.wait_idle(2.0)
    doc = client.get(f"/api/lab/runs/{res.json()['id']}").json()
    assert doc["status"] == "passed" and doc["recovery_s"] is None
    assert len(doc["series"]) >= 3 and "13 phút" in doc["result"]

    _clock2, clients2, runner2, client2 = _env()
    _login(client2)
    r2 = client2.post(
        "/api/lab/runs", json={"scenario": "scale_poller"}, headers={"X-Lab-Request": "1"}
    )
    assert runner2.wait_idle(2.0)
    assert client2.get(f"/api/lab/runs/{r2.json()['id']}").json()["status"] == "failed"
    assert clients2.proxy.reset_calls >= 1


def test_poll_alerts_spark_only_skips_alert_consumer() -> None:
    clock = FakeClock()

    class _Ctx:
        mono = clock.monotonic
        sleep = clock.sleep

        def check_stop(self) -> None:
            pass

    tx_hash = "0x" + "a" * 64
    msgs = [
        FakeMsg(
            json.dumps({"tx_hash": tx_hash, "tag": "consumer"}).encode(),
            _headers=[("producer", b"alert-consumer")],
        ),
        FakeMsg(json.dumps({"tx_hash": tx_hash, "tag": "spark"}).encode()),
    ]

    class _Consumer:
        def poll(self, _timeout: float) -> FakeMsg | None:
            return msgs.pop(0) if msgs else None

    kept = poll_alerts(_Ctx(), _Consumer(), tx_hash, 5.0, stop_on_first=False, spark_only=True)
    assert [ev["tag"] for ev, _ts in kept] == ["spark"]
