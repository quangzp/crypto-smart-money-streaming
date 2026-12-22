"""Test 10 kịch bản mới, precheck, DAG cleanup và whitelist xóa pod của ``smplatform.lab``."""

# ruff: noqa: B023 - các hàm giả chỉ được gọi ngay trong vòng lặp tạo ra chúng
from __future__ import annotations

import json
import threading
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from test_lab import (
    FakeClock,
    FakeK8s,
    FakeKafka,
    FakeMetricsApi,
    FakeProm,
    FakeProxy,
    FakeRedis,
    _pod,
)

from smplatform.lab.app import create_app
from smplatform.lab.clients import (
    AirflowClient,
    Clients,
    K8sClient,
    QuorumRefusedError,
    summarize_components,
)
from smplatform.lab.flows import _ApiLoadRunner, run_scale_api
from smplatform.lab.helpers import parse_iso_ts, ready_elapsed
from smplatform.lab.runner import LabRunner, PrecheckError
from smplatform.lab.scenarios import SCENARIO_FUNCS
from smplatform.serving.cache import Cache


def _ip_pod(name: str, app_name: str, uid: str, ip: str) -> dict[str, Any]:
    pod = _pod(name, app_name, uid=uid)
    pod["status"]["podIP"] = ip
    return pod


def _more_pods() -> list[dict[str, Any]]:
    return [
        _pod("simulator-0", "simulator"),
        _pod("poller-0", "poller"),
        _pod("poller-1", "poller"),
        *(_pod(f"kafka-controller-{i}", "kafka", uid=f"k-{i}") for i in range(3)),
        _pod(
            "smart-money-stream-driver",
            uid="drv-1",
            labels={"sparkoperator.k8s.io/app-name": "smart-money-stream", "spark-role": "driver"},
        ),
        _pod("smart-money-pipeline-abc-exec-1"),
        *(_pod(f"minio-{i}", "minio", uid=f"m-{i}") for i in range(4)),
        *(_ip_pod(f"cassandra-{i}", "cassandra", f"c-{i}", f"10.0.0.{10 + i}") for i in range(3)),
        *(_ip_pod(f"redis-node-{i}", "redis", f"r-{i}", f"10.0.1.{10 + i}") for i in range(3)),
        *(_pod(f"metrics-api-{i}", "metrics-api", uid=f"a-{i}") for i in range(3)),
        _pod("hive-metastore-7d9c-aa11", "hive-metastore", uid="h-0"),
        _pod("hive-metastore-7d9c-bb22", "hive-metastore", uid="h-1"),
    ]


class _K8s(FakeK8s):
    def __init__(self) -> None:
        super().__init__()
        self.pods = _more_pods()
        self.on_delete: Any = None

    def delete_pod(self, name: str) -> None:
        super().delete_pod(name)
        if self.on_delete is not None:
            self.on_delete(name, self)


class _Prom(FakeProm):
    def __init__(self) -> None:
        super().__init__()
        self.values['sum(stream_input_rows_total{query="bronze"})'] = 1000.0


class _MetricsApi(FakeMetricsApi):
    def __init__(self) -> None:
        super().__init__()
        self.alerts_items = [
            {"tx_hash": "0x1", "signal_state": "final"},
            {"tx_hash": "0x2", "signal_state": "final"},
            {"tx_hash": "0x3", "signal_state": "provisional"},
        ]
        self.probe_errors_left = 0

    def alerts(self, _limit: int = 200) -> dict[str, Any]:
        return {"items": list(self.alerts_items), "finalized_through": 1}

    def probe_overview(self, _timeout: float = 2.0) -> bool:
        if self.probe_errors_left > 0:
            self.probe_errors_left -= 1
            return False
        return True


class _Kafka(FakeKafka):
    def __init__(self, *, extra_alert: bool = False) -> None:
        super().__init__()
        self.extra_alert = extra_alert
        self.probe_results = [False, True]

    def produce_one(self, topic: str, key: str, value: str) -> None:
        super().produce_one(topic, key, value)
        if topic == "transfers.v1" and self.extra_alert:
            self.topics["alerts.v1"][0].append(self.topics["alerts.v1"][0][-1])
            self.offsets["alerts.v1"][0] += 1

    def probe_produce(self, _topic: str, _key: str, _value: str) -> bool:
        return self.probe_results.pop(0) if self.probe_results else True


class _Redis(FakeRedis):
    def __init__(self) -> None:
        super().__init__()
        self.kv: dict[str, str] = {}
        self.master_seq = [
            "redis-node-1.redis-headless.svc",
            "redis-node-1.redis-headless.svc",
            "10.0.1.12",
        ]
        self.last_master = self.master_seq[0]

    def discover_master(self) -> str:
        if self.master_seq:
            self.last_master = self.master_seq.pop(0)
        return self.last_master

    def set_and_wait(self, key: str, value: str, **_kw: Any) -> int:
        self.kv[key] = value
        return 1

    def get_value(self, key: str) -> str | None:
        return self.kv.get(key)

    def set_value(self, key: str, value: str, **_kw: Any) -> None:
        self.kv[key] = value


class FakeS3:
    def __init__(self, *, read_fails_left: int = 0) -> None:
        self.objects: dict[str, bytes] = {}
        self.deleted_prefixes: list[str] = []
        self.read_fails_left = read_fails_left

    def put(self, path: str, data: bytes) -> None:
        self.objects[path] = data

    def get(self, path: str) -> bytes:
        if self.read_fails_left > 0:
            self.read_fails_left -= 1
            raise OSError("minio read error")
        return self.objects[path]

    def delete_prefix(self, prefix: str) -> None:
        self.deleted_prefixes.append(prefix)


class FakeCassandra:
    def __init__(self, *, refuse_quorum: bool = True) -> None:
        self.refuse_quorum = refuse_quorum
        self.down_nodes = 0
        self.rows: dict[str, str] = {}

    def setup_drill_role(self, _role: str, _pw: str) -> None:
        pass

    def open_drill_session(self, _ip: str, _role: str, _pw: str) -> Any:
        cass = self

        class _S:
            def write(self, key: str, value: str, consistency: str = "QUORUM") -> None:
                if consistency == "QUORUM" and cass.down_nodes >= 2 and cass.refuse_quorum:
                    raise QuorumRefusedError("Unavailable")
                cass.rows[key] = value

            def read(self, key: str, consistency: str = "QUORUM") -> str | None:
                if consistency == "QUORUM" and cass.down_nodes >= 2 and cass.refuse_quorum:
                    raise QuorumRefusedError("Unavailable")
                if consistency == "ONE" and cass.down_nodes >= 2:
                    cass.down_nodes = 0
                return cass.rows.get(key)

            def close(self) -> None:
                pass

        return _S()


class FakeAirflow:
    def __init__(
        self,
        *,
        is_paused: bool = True,
        active: list[dict[str, Any]] | None = None,
        tasks: tuple[str, ...] = ("gold_wallets", "analytics"),
    ) -> None:
        self.is_paused = is_paused
        self.active = list(active or [])
        self.tasks = tasks
        self.paused_calls: list[bool] = []
        self.triggered: list[str] = []
        self.patched_states: list[tuple[str, str]] = []
        self.polls = 0
        self.patched_at_poll: list[int] = []
        self.on_poll: Any = None
        self.scheduled: list[str] = []

    def active_runs(self, _dag_id: str) -> list[dict[str, Any]]:
        return list(self.active)

    def get_dag(self, dag_id: str) -> dict[str, Any]:
        return {"dag_id": dag_id, "is_paused": self.is_paused}

    def set_paused(self, _dag_id: str, paused: bool) -> dict[str, Any]:
        self.is_paused = paused
        self.paused_calls.append(paused)
        if not paused:
            self.active = [{"dag_run_id": rid, "state": "queued"} for rid in self.scheduled]
        return {"is_paused": paused}

    def trigger_dag(self, _dag_id: str, dag_run_id: str) -> dict[str, Any]:
        self.triggered.append(dag_run_id)
        return {"dag_run_id": dag_run_id, "state": "queued"}

    def get_dag_run(self, _dag_id: str, dag_run_id: str) -> dict[str, Any]:
        self.polls += 1
        if self.on_poll is not None:
            return self.on_poll(self.polls, dag_run_id)
        return {"dag_run_id": dag_run_id, "state": "success" if self.polls >= 2 else "running"}

    def get_task_instances(self, _dag_id: str, _dag_run_id: str) -> list[dict[str, Any]]:
        state = "success" if self.polls >= 2 else "running"
        return [
            {
                "task_id": tid,
                "state": state,
                "try_number": 1,
                "start_date": "2026-12-21T01:00:00Z",
                "end_date": "2026-12-21T01:05:00Z" if state == "success" else None,
            }
            for tid in self.tasks
        ]

    def set_dag_run_state(self, _dag_id: str, dag_run_id: str, state: str) -> dict[str, Any]:
        self.patched_states.append((dag_run_id, state))
        self.patched_at_poll.append(self.polls)
        self.active = [r for r in self.active if r["dag_run_id"] != dag_run_id]
        return {"dag_run_id": dag_run_id, "state": state}


def _env(
    *,
    scenarios: dict[str, Any] | None = None,
    tcp_probe: Any = None,
    s3: Any = None,
    cassandra: Any = None,
    airflow: Any = None,
    kafka: Any = None,
) -> tuple[FakeClock, Clients, LabRunner, TestClient]:
    clock = FakeClock()
    clients = Clients(
        k8s=_K8s(),
        proxy=FakeProxy(),
        prom=_Prom(),
        metrics_api=_MetricsApi(),
        kafka=kafka or _Kafka(),
        redis=_Redis(),
        s3=s3 or FakeS3(),
        cassandra=cassandra or FakeCassandra(),
        airflow=airflow or FakeAirflow(),
        tcp_probe=tcp_probe or (lambda _h, _p, _t: True),
    )
    runner = LabRunner(
        clients,
        scenarios=scenarios,
        clock=clock.now,
        monotonic=clock.monotonic,
        sleep_fn=clock.sleep,
    )
    client = TestClient(create_app(runner, "pw", clock=clock.now), base_url="https://testserver")
    client.post("/api/lab/login", json={"password": "pw"}, headers={"X-Lab-Request": "1"})
    return clock, clients, runner, client


def _run(client: TestClient, runner: LabRunner, scenario: str) -> dict[str, Any]:
    res = client.post("/api/lab/runs", json={"scenario": scenario}, headers={"X-Lab-Request": "1"})
    assert res.status_code == 202, res.text
    assert runner.wait_idle(5.0)
    return client.get(f"/api/lab/runs/{res.json()['id']}").json()


def test_catalog_order_and_delete_whitelist(tmp_path: Any) -> None:
    _clock, _cl, _r, client = _env()
    ids = [s["id"] for s in client.get("/api/lab/scenarios").json()]
    assert ids == [
        "whale_alert",
        "replay_day",
        "daily_batch",
        "batch_finalize",
        "kafka_broker",
        "kafka_quorum",
        "bad_source",
        "minio_node",
        "cassandra_nodes",
        "redis_master",
        "spark_driver",
        "hive_metastore",
        "scale_poller",
        "scale_spark",
        "scale_api",
    ]
    (tmp_path / "token").write_text("tok")
    k8s = K8sClient(sa_dir=str(tmp_path))
    deleted: list[str] = []

    def _delete_transport(req: httpx.Request) -> httpx.Response:
        deleted.append(req.url.path)
        return httpx.Response(200)

    k8s._http = httpx.Client(  # type: ignore[assignment]
        base_url="https://k8s", transport=httpx.MockTransport(_delete_transport)
    )
    for ok_pod in (
        "kafka-controller-0",
        "minio-3",
        "cassandra-1",
        "redis-node-2",
        "hive-metastore-7d9c6b-xk2mn",
        "smart-money-stream-driver",
    ):
        k8s.delete_pod(ok_pod)
    assert len(deleted) == 6
    bad_pods = ("kafka-controller-3", "minio-4", "poller-0", "metrics-api-0", "hive-metastore-bad")
    for bad_pod in bad_pods:
        with pytest.raises(ValueError):
            k8s.delete_pod(bad_pod)


def test_precheck_messages() -> None:
    _clock, clients, runner, _c = _env()
    clients.k8s.pods[8]["status"]["conditions"] = [{"type": "Ready", "status": "False"}]
    runner.precheck("whale_alert")
    with pytest.raises(PrecheckError, match=r"MinIO chưa đủ pod \(3/4\)"):
        runner.precheck("replay_day")

    clients.k8s.pods = _more_pods()
    clients.k8s.pods.append(_pod("poller-2", "poller"))
    with pytest.raises(PrecheckError, match="Poller đang có 3 pod, đợi KEDA giảm về 2 rồi chạy"):
        runner.precheck("scale_poller")

    clients.k8s.pods = _more_pods()
    clients.k8s.pods.append(_pod("metrics-api-3", "metrics-api"))
    with pytest.raises(PrecheckError, match="API đang có 4 pod, đợi giảm về 3 rồi chạy"):
        runner.precheck("scale_api")


def test_replay_day_pass_and_fail() -> None:
    for fail_metric in (False, True):
        clock, clients, runner, client = _env()
        n = {"i": 0}

        def drive(_c: FakeClock) -> None:
            if clients.redis.cursors["0xaaa"] < 20_000:
                n["i"] += 1
                if n["i"] == 1:
                    clients.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 50.0
                    clients.kafka.offsets["transfers.v1"][0] += 50
                elif n["i"] == 2:
                    clients.prom.values['max(poller_lag_blocks{namespace="smart-money"})'] = 0.0
                    clients.prom.values['sum(stream_input_rows_total{query="bronze"})'] = 1050.0
                    clients.prom.values['sum(stream_input_rows_total{query="silver_gold"})'] = (
                        1050.0
                    )
                    if fail_metric:
                        clients.metrics_api.daily["exchange_inflow"] = [(1_789_948_800, 999.0)]

        clock.on_sleep = drive
        doc = _run(client, runner, "replay_day")
        assert doc["status"] == ("failed" if fail_metric else "passed")
        assert doc["series_name"] == ""


def test_airflow_dags_restore_pause_stop_and_token_refresh() -> None:
    calls = {"tok": 0}

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/auth/token":
            calls["tok"] += 1
            return httpx.Response(200, json={"access_token": f"t-{calls['tok']}"})
        if req.headers.get("authorization") == "Bearer t-1":
            return httpx.Response(401)
        return httpx.Response(200, json={"dag_id": "smart_money_daily", "is_paused": True})

    af_http = AirflowClient("http://af", "admin", "pw", transport=httpx.MockTransport(handler))
    assert af_http.get_dag("smart_money_daily")["is_paused"] is True and calls["tok"] == 2

    af_busy = FakeAirflow(active=[{"dag_run_id": "r0", "state": "running"}])
    _c, _cl, runner0, client0 = _env(airflow=af_busy)
    doc0 = _run(client0, runner0, "daily_batch")
    assert doc0["status"] == "failed" and af_busy.triggered == []

    af = FakeAirflow(is_paused=True)
    af.scheduled = ["scheduled__1"]
    _c1, _cl1, runner1, client1 = _env(airflow=af)
    doc1 = _run(client1, runner1, "daily_batch")
    assert doc1["status"] == "passed" and af.paused_calls == [False, True]
    assert af.patched_states == [("scheduled__1", "failed")]
    # lượt theo lịch bị hủy ngay khi mở lịch, trước lần hỏi trạng thái đầu tiên
    assert af.patched_at_poll == [0]
    assert next(s for s in doc1["steps"] if s["id"] == "gold_wallets")["started_at"] is not None

    batch_tasks = (
        "prices",
        "ingest",
        "bronze",
        "silver",
        "gate",
        "gold",
        "publish",
        "finalize",
        "verify",
    )
    af2 = FakeAirflow(is_paused=False, tasks=batch_tasks)
    _c2, _cl2, runner2, client2 = _env(airflow=af2)
    doc2 = _run(client2, runner2, "batch_finalize")
    assert doc2["status"] == "passed"
    assert next(f["value"] for f in doc2["facts"] if f["label"] == "Cảnh báo đã chốt") == "2"

    entered, release = threading.Event(), threading.Event()
    af3 = FakeAirflow(is_paused=True)
    af3.on_poll = lambda _n, rid: (
        entered.set(),
        release.wait(2.0),
        {"dag_run_id": rid, "state": "running"},
    )[2]
    _clock3, _cl3, runner3, c3 = _env(airflow=af3)
    r = c3.post("/api/lab/runs", json={"scenario": "daily_batch"}, headers={"X-Lab-Request": "1"})
    assert entered.wait(2.0)
    c3.post(f"/api/lab/runs/{r.json()['id']}/stop", headers={"X-Lab-Request": "1"})
    release.set()
    assert runner3.wait_idle(2.0)
    assert c3.get(f"/api/lab/runs/{r.json()['id']}").json()["status"] == "stopped"
    assert af3.patched_states == [(af3.triggered[0], "failed")]
    assert af3.paused_calls == [False, True]


def test_fault_scenarios_pass_and_fail() -> None:
    _c, _cl, r_ok, c_ok = _env()
    assert _run(c_ok, r_ok, "kafka_quorum")["status"] == "passed"
    fk = _Kafka()
    fk.probe_results = [True, True]
    _c, _cl, r_bad, c_bad = _env(kafka=fk)
    assert _run(c_bad, r_bad, "kafka_quorum")["status"] == "failed"

    _c, cl_m, r_m, c_m = _env(s3=FakeS3(read_fails_left=1))
    doc_m = _run(c_m, r_m, "minio_node")
    assert doc_m["status"] == "passed" and len(cl_m.s3.deleted_prefixes) == 1
    _c, _cl, r_mb, c_mb = _env(s3=FakeS3(read_fails_left=3))
    assert _run(c_mb, r_mb, "minio_node")["status"] == "failed"

    for refuse, expect in ((True, "passed"), (False, "failed")):
        _c, cl_c, r_c, c_c = _env(cassandra=FakeCassandra(refuse_quorum=refuse))
        cl_c.k8s.on_delete = lambda name, _k, c=cl_c.cassandra: (
            setattr(c, "down_nodes", c.down_nodes + 1) if name.startswith("cassandra-") else None
        )
        assert _run(c_c, r_c, "cassandra_nodes")["status"] == expect

    _c, _cl, r_r, c_r = _env()
    assert _run(c_r, r_r, "redis_master")["status"] == "passed"
    _c, cl_rb, r_rb, c_rb = _env()
    cl_rb.metrics_api.probe_errors_left = 2
    assert _run(c_rb, r_rb, "redis_master")["status"] == "failed"

    _c, _cl, r_s, c_s = _env()
    d_ok = _run(c_s, r_s, "spark_driver")
    assert d_ok["status"] == "passed" and d_ok["recovery_s"] is not None
    _c, _cl, r_sb, c_sb = _env(kafka=_Kafka(extra_alert=True))
    assert _run(c_sb, r_sb, "spark_driver")["status"] == "failed"

    cnt = {"n": 0}

    def probe_1_fail(_h: str, _p: int, _t: float) -> bool:
        cnt["n"] += 1
        return cnt["n"] != 5

    _c, _cl, r_h, c_h = _env(tcp_probe=probe_1_fail)
    assert _run(c_h, r_h, "hive_metastore")["status"] == "passed"

    cnt2 = {"n": 0}

    def probe_3_fail(_h: str, _p: int, _t: float) -> bool:
        cnt2["n"] += 1
        return cnt2["n"] > 3

    _c, _cl, r_hb, c_hb = _env(tcp_probe=probe_3_fail)
    assert _run(c_hb, r_hb, "hive_metastore")["status"] == "failed"


def test_scale_api_pass_fail_and_loader() -> None:
    for err_count, expect in ((0, "passed"), (1, "failed")):
        stats = {"total": 0, "errors": err_count, "ticks": 0}

        class _FakeLoader:
            def snapshot(self) -> tuple[int, int, list[float]]:
                return stats["total"], stats["errors"], [0.01, 0.02, 0.04]

            def stop(self) -> None:
                pass

        fake_scale = {
            **SCENARIO_FUNCS,
            "scale_api": lambda ctx, cl: run_scale_api(
                ctx, cl, start_load=lambda _c, _e: _FakeLoader()
            ),
        }
        clock, clients, runner, client = _env(scenarios=fake_scale)

        def on_sleep(_c: FakeClock) -> None:
            stats["ticks"] += 1
            stats["total"] += 50
            if stats["ticks"] == 2:
                clients.k8s.pods.extend(
                    _pod(f"metrics-api-{i}", "metrics-api") for i in range(3, 6)
                )

        clock.on_sleep = on_sleep
        doc = _run(client, runner, "scale_api")
        assert doc["status"] == expect
        assert doc["series_name"] == "Yêu cầu/giây" and len(doc["series"]) >= 2

    done = threading.Event()
    stop_ev = threading.Event()
    seen_paths: set[str] = set()

    def req_fn(_client: httpx.Client, path: str) -> int:
        seen_paths.add(path)
        if len(seen_paths) >= 3:
            done.set()
        return 500 if "alerts" in path else 200

    loader = _ApiLoadRunner("http://metrics-api", stop_ev, workers=4, request_fn=req_fn)
    assert done.wait(2.0)
    loader.stop()
    total_reqs, errors, lats = loader.snapshot()
    assert total_reqs >= 3 and errors >= 1 and len(lats) == total_reqs


def test_ready_elapsed_uses_kubernetes_ready_mark() -> None:
    def pod(mark: str) -> dict[str, Any]:
        cond = {"type": "Ready", "status": "True", "lastTransitionTime": mark}
        return {"status": {"conditions": [cond]}}

    killed_at = parse_iso_ts("2026-12-21T17:00:00Z")
    old, new = pod("2026-12-21T10:00:00Z"), pod("2026-12-21T17:00:12Z")
    assert ready_elapsed([old, new], killed_at, 45.0) == 12.0
    assert ready_elapsed([old], killed_at, 45.0) == 45.0


def test_failed_airflow_cancel_still_closes_schedule() -> None:
    af = FakeAirflow(is_paused=True)
    af.on_poll = lambda _n, rid: {"dag_run_id": rid, "state": "running"}

    def boom(*_a: Any) -> dict[str, Any]:
        raise RuntimeError("airflow lỗi")

    af.set_dag_run_state = boom
    _c, _cl, runner, client = _env(airflow=af)
    assert _run(client, runner, "daily_batch")["status"] == "failed"
    assert af.is_paused is True


def test_cache_skips_redis_while_down(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = {"t": 100.0}
    monkeypatch.setattr("smplatform.serving.cache.time.monotonic", lambda: clock["t"])

    class DownRedis:
        calls = 0

        def get(self, _key: str) -> None:
            self.calls += 1
            raise TimeoutError

        setex = get

    cache, down = Cache(), DownRedis()
    cache._redis = down
    assert cache.get_or_set("k", lambda: 1) == 1
    assert cache.get_or_set("k", lambda: 2) == 1
    assert down.calls == 1
    clock["t"] += 6.0
    cache.get_or_set("k", lambda: 2)
    assert down.calls == 2


def test_finished_executor_is_not_counted_as_missing() -> None:
    label = "sparkoperator.k8s.io/app-name"
    driver = _pod("smart-money-stream-driver", "x")
    driver["metadata"]["labels"][label] = "smart-money-stream"
    old_exec = _pod("smart-money-pipeline-abc-exec-1", "x")
    old_exec["status"] = {"phase": "Succeeded", "conditions": []}
    spark = next(c for c in summarize_components([driver, old_exec]) if c["id"] == "spark")
    assert (spark["ready"], spark["total"], spark["status"]) == (1, 1, "ok")


def test_trigger_dag_sends_logical_date() -> None:
    sent: list[dict[str, Any]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/auth/token":
            return httpx.Response(201, json={"access_token": "t"})
        sent.append(json.loads(req.content))
        return httpx.Response(200, json={})

    af = AirflowClient("http://af", "admin", "pw", transport=httpx.MockTransport(handler))
    af.trigger_dag("smart_money_daily", "lab-1")
    assert parse_iso_ts(sent[0]["logical_date"]) is not None and sent[0]["dag_run_id"] == "lab-1"
