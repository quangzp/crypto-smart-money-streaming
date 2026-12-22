"""Client kết nối K8s, faultproxy, Prometheus, Metrics API, Kafka, Redis, S3, Cassandra, Airflow."""

from __future__ import annotations

import datetime as dt
import fnmatch
import math
import os
import re
import socket
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
KAFKA_PODS = frozenset({"kafka-controller-0", "kafka-controller-1", "kafka-controller-2"})
DELETE_POD_RE = re.compile(
    r"kafka-controller-[012]|minio-[0-3]|cassandra-[012]|redis-node-[012]"
    r"|hive-metastore-[a-z0-9]+-[a-z0-9]+|smart-money-stream-driver"
)
FIXED_TOTALS = {"kafka": 3, "minio": 4, "cassandra": 3, "redis": 3}
COMPONENTS: tuple[tuple[str, str, str | None], ...] = (
    ("simulator", "Simulator", "simulator"),
    ("poller", "Poller", "poller"),
    ("kafka", "Kafka", "kafka"),
    ("spark", "Spark Streaming", None),
    ("minio", "MinIO", "minio"),
    ("cassandra", "Cassandra", "cassandra"),
    ("redis", "Redis", "redis"),
    ("api", "Metrics API", "metrics-api"),
)


class QuorumRefusedError(RuntimeError):
    """Cassandra từ chối truy vấn khi không đủ bản sao cho consistency yêu cầu."""


def is_terminating(pod: dict[str, Any]) -> bool:
    return pod.get("metadata", {}).get("deletionTimestamp") is not None


def is_ready(pod: dict[str, Any]) -> bool:
    if is_terminating(pod):
        return False
    status = pod.get("status") or {}
    if status.get("phase") != "Running":
        return False
    return any(
        c.get("type") == "Ready" and c.get("status") == "True"
        for c in (status.get("conditions") or [])
    )


def is_spark_driver(pod: dict[str, Any]) -> bool:
    meta = pod.get("metadata") or {}
    labels = meta.get("labels") or {}
    if labels.get("sparkoperator.k8s.io/app-name") != "smart-money-stream":
        return False
    role = labels.get("spark-role")
    return role == "driver" or (not role and str(meta.get("name", "")).endswith("-driver"))


def _matches_component(pod: dict[str, Any], cid: str, label_name: str | None) -> bool:
    meta = pod.get("metadata") or {}
    name = str(meta.get("name") or "")
    labels = meta.get("labels") or {}
    if cid == "spark":
        return labels.get(
            "sparkoperator.k8s.io/app-name"
        ) == "smart-money-stream" or fnmatch.fnmatchcase(name, "smart-money-pipeline-*-exec-*")
    if cid == "minio" and name.startswith("minio-console"):
        return False
    return labels.get("app.kubernetes.io/name") == label_name


def summarize_components(pods: list[dict[str, Any]] | None) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for cid, display, label_name in COMPONENTS:
        if pods is None:
            out.append(
                {
                    "id": cid,
                    "name": display,
                    "ready": 0,
                    "total": FIXED_TOTALS.get(cid, 1),
                    "status": "down",
                }
            )
            continue
        matched = [p for p in pods if _matches_component(p, cid, label_name)]
        if cid in FIXED_TOTALS:
            total = FIXED_TOTALS[cid]
            ready = sum(1 for p in matched if is_ready(p))
        else:
            # Executor của driver đã chết nằm lại ở trạng thái Completed, không phải pod đang thiếu
            live = [
                p
                for p in matched
                if not is_terminating(p)
                and (p.get("status") or {}).get("phase") not in ("Succeeded", "Failed")
            ]
            total = max(1, len(live))
            ready = sum(1 for p in live if is_ready(p))
        status = "ok" if ready >= total else ("down" if ready == 0 else "degraded")
        out.append({"id": cid, "name": display, "ready": ready, "total": total, "status": status})
    return out


class K8sClient:
    """Gọi Kubernetes API; đọc lại ServiceAccount token mỗi request để chịu rotation."""

    def __init__(
        self,
        namespace: str = "smart-money",
        base_url: str = "https://kubernetes.default.svc",
        sa_dir: str = SA_DIR,
    ) -> None:
        self.namespace = namespace
        self._sa_dir = Path(sa_dir)
        ca_path = self._sa_dir / "ca.crt"
        verify: str | bool = str(ca_path) if ca_path.exists() else True
        self._http = httpx.Client(base_url=base_url.rstrip("/"), verify=verify, timeout=10.0)

    def _headers(self) -> dict[str, str]:
        token = (self._sa_dir / "token").read_text(encoding="utf-8").strip()
        return {"Authorization": f"Bearer {token}"}

    def list_pods(self) -> list[dict[str, Any]]:
        resp = self._http.get(f"/api/v1/namespaces/{self.namespace}/pods", headers=self._headers())
        resp.raise_for_status()
        return list(resp.json().get("items") or [])

    def get_pod(self, name: str) -> dict[str, Any] | None:
        resp = self._http.get(
            f"/api/v1/namespaces/{self.namespace}/pods/{name}", headers=self._headers()
        )
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        return dict(resp.json())

    def delete_pod(self, name: str) -> None:
        if not DELETE_POD_RE.fullmatch(name):
            raise ValueError(f"Không được phép xóa pod '{name}'")
        resp = self._http.delete(
            f"/api/v1/namespaces/{self.namespace}/pods/{name}",
            params={"gracePeriodSeconds": 0},
            headers=self._headers(),
        )
        resp.raise_for_status()

    def get_hpa(self, name: str = "keda-hpa-poller") -> tuple[int | None, int | None]:
        resp = self._http.get(
            f"/apis/autoscaling/v2/namespaces/{self.namespace}/horizontalpodautoscalers/{name}",
            headers=self._headers(),
        )
        resp.raise_for_status()
        status = resp.json().get("status") or {}
        return status.get("currentReplicas"), status.get("desiredReplicas")


class ProxyClient:
    def __init__(self, base_url: str) -> None:
        self._http = httpx.Client(base_url=base_url.rstrip("/"), timeout=10.0)

    def faults(self) -> dict[str, Any]:
        resp = self._http.get("/_proxy/faults")
        resp.raise_for_status()
        return dict(resp.json())

    def set_faults(self, cfg: dict[str, Any]) -> dict[str, Any]:
        resp = self._http.put("/_proxy/faults", json=cfg)
        resp.raise_for_status()
        return dict(resp.json())

    def reset(self) -> dict[str, Any]:
        resp = self._http.post("/_proxy/reset")
        resp.raise_for_status()
        return dict(resp.json())

    def stats(self) -> dict[str, Any]:
        resp = self._http.get("/_proxy/stats")
        resp.raise_for_status()
        return dict(resp.json())


class PrometheusClient:
    def __init__(self, base_url: str) -> None:
        self._http = httpx.Client(base_url=base_url.rstrip("/"), timeout=10.0)

    def query_scalar(self, query: str) -> float | None:
        resp = self._http.get("/api/v1/query", params={"query": query})
        resp.raise_for_status()
        body = resp.json()
        if body.get("status") != "success":
            return None
        result = (body.get("data") or {}).get("result") or []
        if not result:
            return None
        value = float(result[0]["value"][1])
        return value if math.isfinite(value) else None


class MetricsApiClient:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self._http = httpx.Client(base_url=self.base_url, timeout=15.0)

    def health(self) -> dict[str, Any]:
        resp = self._http.get("/api/v1/health")
        resp.raise_for_status()
        return dict(resp.json())

    def overview(self) -> dict[str, Any]:
        resp = self._http.get("/api/v1/assets/eth/overview")
        resp.raise_for_status()
        return dict(resp.json())

    def alerts(self, limit: int = 200) -> dict[str, Any]:
        resp = self._http.get("/api/v1/alerts", params={"limit": limit})
        resp.raise_for_status()
        return dict(resp.json())

    def daily_metric(self, metric_id: str) -> list[tuple[int, float]]:
        resp = self._http.get(
            f"/api/v1/assets/eth/metrics/{metric_id}",
            params={"interval": "1d", "range": "30d", "price": "false"},
        )
        resp.raise_for_status()
        return [(int(ts), float(v)) for ts, v in (resp.json().get("points") or [])]

    def probe_overview(self, timeout: float = 2.0) -> bool:
        try:
            resp = httpx.get(f"{self.base_url}/api/v1/assets/eth/overview", timeout=timeout)
            return resp.status_code < 400
        except Exception:
            return False


class KafkaClient:
    def __init__(self, bootstrap: str) -> None:
        self.bootstrap = bootstrap

    def _consumer(self, prefix: str) -> Any:
        from confluent_kafka import Consumer

        return Consumer(
            {
                "bootstrap.servers": self.bootstrap,
                "group.id": f"lab-{prefix}-{uuid.uuid4().hex[:8]}",
                "enable.auto.commit": False,
            }
        )

    def topic_metadata(self, topic: str) -> dict[int, dict[str, Any]]:
        c = self._consumer("meta")
        try:
            md = c.list_topics(topic, timeout=10)
            t = md.topics.get(topic)
            if t is None or t.error is not None:
                err = t.error if t is not None else "không tồn tại"
                raise RuntimeError(f"Topic '{topic}' không khả dụng: {err}")
            return {
                pid: {
                    "leader": p.leader,
                    "leader_host": md.brokers[p.leader].host if p.leader in md.brokers else "",
                    "replicas": list(p.replicas),
                    "isrs": list(p.isrs),
                }
                for pid, p in t.partitions.items()
            }
        finally:
            c.close()

    def end_offsets(self, topic: str) -> dict[int, int]:
        from confluent_kafka import TopicPartition

        c = self._consumer("wm")
        try:
            md = c.list_topics(topic, timeout=10)
            t = md.topics.get(topic)
            if t is None or t.error is not None:
                raise RuntimeError(f"Topic '{topic}' không khả dụng")
            out: dict[int, int] = {}
            for pid in t.partitions:
                _lo, hi = c.get_watermark_offsets(TopicPartition(topic, pid), timeout=10)
                out[pid] = int(hi)
            return out
        finally:
            c.close()

    def produce_one(self, topic: str, key: str, value: str) -> None:
        from confluent_kafka import Producer

        errors: list[str] = []
        p = Producer(
            {"bootstrap.servers": self.bootstrap, "acks": "all", "enable.idempotence": True}
        )

        def on_delivery(err, _msg) -> None:
            if err is not None:
                errors.append(str(err))

        p.produce(topic, key=key.encode(), value=value.encode(), on_delivery=on_delivery)
        remaining = p.flush(30)
        if remaining or errors:
            raise RuntimeError(f"Gửi Kafka thất bại (còn {remaining}, lỗi {errors[:2]})")

    def probe_produce(self, topic: str, key: str, value: str) -> bool:
        from confluent_kafka import Producer

        acks: list[bool] = []
        p = Producer(
            {
                "bootstrap.servers": self.bootstrap,
                "acks": "all",
                "enable.idempotence": False,
                "delivery.timeout.ms": 8000,
                "request.timeout.ms": 4000,
            }
        )

        def on_delivery(err, _msg) -> None:
            acks.append(err is None)

        p.produce(topic, key=key.encode(), value=value.encode(), on_delivery=on_delivery)
        remaining = p.flush(12)
        return remaining == 0 and acks == [True]

    def open_producer(self) -> Any:
        from confluent_kafka import Producer

        return Producer(
            {
                "bootstrap.servers": self.bootstrap,
                "acks": "all",
                "enable.idempotence": True,
                "delivery.timeout.ms": 120_000,
                "linger.ms": 10,
            }
        )

    def open_consumer(self, topic: str, offsets: dict[int, int]) -> Any:
        from confluent_kafka import TopicPartition

        c = self._consumer("read")
        c.assign([TopicPartition(topic, pid, off) for pid, off in offsets.items()])
        return c


class RedisClient:
    def __init__(
        self,
        connect_fn: Callable[[], Any] | None = None,
        sentinel_fn: Callable[[], Any] | None = None,
    ) -> None:
        self._custom_connect = connect_fn is not None
        if connect_fn is None:
            from smplatform.infra.redis import configured, connect

            def _default_connect() -> Any:
                return connect() if configured() else None

            connect_fn = _default_connect
        self._connect_fn = connect_fn
        self._sentinel_fn = sentinel_fn

    def _require(self) -> Any:
        r = self._connect_fn()
        if r is None:
            raise RuntimeError("Redis chưa được cấu hình")
        return r

    def _sentinel(self) -> tuple[Any, str, str | None]:
        if self._sentinel_fn is not None:
            return self._sentinel_fn()
        from redis.sentinel import Sentinel

        sentinel = os.environ.get("REDIS_SENTINEL", "")
        if not sentinel:
            raise RuntimeError("REDIS_SENTINEL chưa được cấu hình")
        password = os.environ.get("REDIS_PASSWORD") or None
        master_name = os.environ.get("REDIS_MASTER", "mymaster")
        hosts = [(h.split(":")[0], int(h.split(":")[1])) for h in sentinel.split(",")]
        s = Sentinel(
            hosts,
            socket_timeout=2.0,
            password=password,
            sentinel_kwargs={"password": password},
        )
        return s, master_name, password

    def _master_conn(self, timeout: float = 5.0) -> Any:
        if not self._custom_connect and os.environ.get("REDIS_SENTINEL"):
            s, master_name, password = self._sentinel()
            return s.master_for(
                master_name,
                socket_timeout=timeout,
                password=password,
                decode_responses=True,
            )
        return self._require()

    def discover_master(self) -> str:
        s, master_name, _password = self._sentinel()
        host, _port = s.discover_master(master_name)
        return str(host)

    def set_and_wait(
        self,
        key: str,
        value: str,
        *,
        ex: int = 3600,
        replicas: int = 1,
        wait_ms: int = 2000,
    ) -> int:
        r = self._master_conn(timeout=max(5.0, wait_ms / 1000.0 + 2.0))
        r.set(key, value, ex=ex)
        return int(r.execute_command("WAIT", replicas, wait_ms))

    def get_value(self, key: str) -> str | None:
        val = self._master_conn().get(key)
        return None if val is None else str(val)

    def set_value(self, key: str, value: str, *, ex: int = 3600) -> None:
        self._master_conn().set(key, value, ex=ex)

    def rewind_cursors(self, blocks: int) -> int:
        r = self._require()
        count = 0
        for key in list(r.scan_iter(match="poller:cursor:*")):
            raw = r.get(key)
            val = int(raw) if raw is not None else 0
            r.set(key, max(0, val - blocks))
            count += 1
        return count

    def push_run(self, run_json: str, limit: int = 50) -> None:
        r = self._connect_fn()
        if r is None:
            return
        r.lpush("lab:runs", run_json)
        r.ltrim("lab:runs", 0, limit - 1)

    def list_runs(self, limit: int = 20) -> list[str]:
        r = self._connect_fn()
        if r is None:
            return []
        return list(r.lrange("lab:runs", 0, limit - 1))


class S3Client:
    def __init__(
        self,
        endpoint: str,
        access_key: str,
        secret_key: str,
        *,
        region: str = "us-east-1",
        connect_timeout: float = 3.0,
        request_timeout: float = 8.0,
    ) -> None:
        self.endpoint = endpoint.strip()
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self.connect_timeout = connect_timeout
        self.request_timeout = request_timeout

    @classmethod
    def from_env(cls) -> S3Client:
        return cls(
            endpoint=os.environ.get("S3_ENDPOINT", "http://minio:9000"),
            access_key=os.environ.get("AWS_ACCESS_KEY_ID", ""),
            secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY", ""),
        )

    def _filesystem(self) -> Any:
        from pyarrow import fs as pafs

        if "://" in self.endpoint:
            scheme, host = self.endpoint.split("://", 1)
        else:
            scheme, host = "http", self.endpoint
        return pafs.S3FileSystem(
            access_key=self.access_key,
            secret_key=self.secret_key,
            endpoint_override=host.rstrip("/"),
            scheme=scheme or "http",
            region=self.region,
            connect_timeout=self.connect_timeout,
            request_timeout=self.request_timeout,
        )

    def put(self, path: str, data: bytes) -> None:
        fs = self._filesystem()
        with fs.open_output_stream(path) as out:
            out.write(data)

    def get(self, path: str) -> bytes:
        fs = self._filesystem()
        with fs.open_input_stream(path) as src:
            return bytes(src.read())

    def delete_prefix(self, prefix: str) -> None:
        fs = self._filesystem()
        fs.delete_dir(prefix.strip("/"))


class _CassandraDrillSession:
    def __init__(self, cluster: Any, session: Any) -> None:
        self._cluster = cluster
        self._session = session

    def write(self, key: str, value: str, consistency: str = "QUORUM") -> None:
        from cassandra import (
            ConsistencyLevel,
            OperationTimedOut,
            ReadTimeout,
            Unavailable,
            WriteTimeout,
        )
        from cassandra.query import SimpleStatement

        stmt = SimpleStatement(
            "INSERT INTO smart_money.lab_kv (k, v) VALUES (%s, %s)",
            consistency_level=getattr(ConsistencyLevel, consistency),
        )
        try:
            self._session.execute(stmt, (key, value))
        except (Unavailable, ReadTimeout, WriteTimeout, OperationTimedOut) as exc:
            raise QuorumRefusedError(str(exc)) from exc

    def read(self, key: str, consistency: str = "QUORUM") -> str | None:
        from cassandra import ConsistencyLevel, OperationTimedOut, ReadTimeout, Unavailable
        from cassandra.query import SimpleStatement

        stmt = SimpleStatement(
            "SELECT v FROM smart_money.lab_kv WHERE k = %s",
            consistency_level=getattr(ConsistencyLevel, consistency),
        )
        try:
            row = self._session.execute(stmt, (key,)).one()
        except (Unavailable, ReadTimeout, OperationTimedOut) as exc:
            raise QuorumRefusedError(str(exc)) from exc
        return None if row is None else str(row.v)

    def close(self) -> None:
        self._cluster.shutdown()


class CassandraClient:
    def __init__(
        self,
        hosts: list[str],
        user: str = "cassandra",
        password: str = "",
        port: int = 9042,
    ) -> None:
        self.hosts = hosts
        self.user = user
        self.password = password
        self.port = port

    @classmethod
    def from_env(cls) -> CassandraClient:
        raw_hosts = os.environ.get("CASSANDRA_HOSTS", "cassandra")
        hosts = [h.strip() for h in raw_hosts.split(",") if h.strip()]
        return cls(
            hosts=hosts or ["cassandra"],
            user=os.environ.get("CASSANDRA_USER", "cassandra"),
            password=os.environ.get("CASSANDRA_PASSWORD", ""),
        )

    def setup_drill_role(self, role: str, password: str) -> None:
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", role):
            raise ValueError(f"Role không hợp lệ: {role}")
        if not re.fullmatch(r"[0-9a-f]+", password):
            raise ValueError("Mật khẩu drill phải là chuỗi hex")
        from cassandra.auth import PlainTextAuthProvider
        from cassandra.cluster import Cluster

        auth = PlainTextAuthProvider(self.user, self.password) if self.user else None
        cluster = Cluster(self.hosts, port=self.port, auth_provider=auth)
        try:
            session = cluster.connect()
            for stmt in (
                "CREATE TABLE IF NOT EXISTS smart_money.lab_kv (k text PRIMARY KEY, v text)",
                f"CREATE ROLE IF NOT EXISTS {role} WITH LOGIN = true",
                f"ALTER ROLE {role} WITH PASSWORD = '{password}'",
                f"GRANT SELECT ON TABLE smart_money.lab_kv TO {role}",
                f"GRANT MODIFY ON TABLE smart_money.lab_kv TO {role}",
            ):
                session.execute(stmt)
        finally:
            cluster.shutdown()

    def open_drill_session(
        self, contact_ip: str, role: str, password: str
    ) -> _CassandraDrillSession:
        from cassandra.auth import PlainTextAuthProvider
        from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
        from cassandra.policies import FallthroughRetryPolicy, WhiteListRoundRobinPolicy

        profile = ExecutionProfile(
            load_balancing_policy=WhiteListRoundRobinPolicy([contact_ip]),
            retry_policy=FallthroughRetryPolicy(),
            request_timeout=5.0,
        )
        cluster = Cluster(
            [contact_ip],
            port=self.port,
            auth_provider=PlainTextAuthProvider(role, password),
            protocol_version=5,
            execution_profiles={EXEC_PROFILE_DEFAULT: profile},
        )
        try:
            session = cluster.connect()
        except Exception:
            cluster.shutdown()
            raise
        return _CassandraDrillSession(cluster, session)


class AirflowClient:
    def __init__(
        self,
        base_url: str,
        username: str = "admin",
        password: str = "",
        transport: Any = None,
    ) -> None:
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            timeout=15.0,
            transport=transport,
        )
        self.username = username
        self.password = password
        self._token: str | None = None

    @classmethod
    def from_env(cls) -> AirflowClient:
        return cls(
            base_url=os.environ.get("AIRFLOW_URL", "http://airflow-api-server:8080"),
            username=os.environ.get("AIRFLOW_USER", "admin"),
            password=os.environ.get("AIRFLOW_PASSWORD", ""),
        )

    def _login(self) -> str:
        resp = self._http.post(
            "/auth/token",
            json={"username": self.username, "password": self.password},
        )
        resp.raise_for_status()
        self._token = str(resp.json()["access_token"])
        return self._token

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        token = self._token or self._login()
        resp = self._http.request(
            method, path, headers={"Authorization": f"Bearer {token}"}, **kwargs
        )
        if resp.status_code == 401:
            token = self._login()
            resp = self._http.request(
                method, path, headers={"Authorization": f"Bearer {token}"}, **kwargs
            )
        resp.raise_for_status()
        return dict(resp.json())

    def active_runs(self, dag_id: str) -> list[dict[str, Any]]:
        data = self._request(
            "GET",
            f"/api/v2/dags/{dag_id}/dagRuns",
            params=[("state", "queued"), ("state", "running")],
        )
        return [r for r in (data.get("dag_runs") or []) if r.get("state") in ("queued", "running")]

    def get_dag(self, dag_id: str) -> dict[str, Any]:
        return self._request("GET", f"/api/v2/dags/{dag_id}")

    def set_paused(self, dag_id: str, paused: bool) -> dict[str, Any]:
        return self._request("PATCH", f"/api/v2/dags/{dag_id}", json={"is_paused": paused})

    def trigger_dag(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
        # DAG ghép tên job Spark từ ts_nodash; không có logical_date thì biến này không tồn tại
        return self._request(
            "POST",
            f"/api/v2/dags/{dag_id}/dagRuns",
            json={
                "logical_date": dt.datetime.now(dt.UTC).isoformat(),
                "dag_run_id": dag_run_id,
            },
        )

    def get_dag_run(self, dag_id: str, dag_run_id: str) -> dict[str, Any]:
        return self._request("GET", f"/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}")

    def get_task_instances(self, dag_id: str, dag_run_id: str) -> list[dict[str, Any]]:
        data = self._request("GET", f"/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances")
        return list(data.get("task_instances") or [])

    def set_dag_run_state(self, dag_id: str, dag_run_id: str, state: str) -> dict[str, Any]:
        return self._request(
            "PATCH",
            f"/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}",
            json={"state": state},
        )


def default_tcp_probe(host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


@dataclass
class Clients:
    k8s: Any
    proxy: Any
    prom: Any
    metrics_api: Any
    kafka: Any
    redis: Any
    namespace: str = "smart-money"
    s3: Any = None
    cassandra: Any = None
    airflow: Any = None
    tcp_probe: Callable[[str, int, float], bool] | None = None

    @classmethod
    def from_env(cls) -> Clients:
        ns = os.environ.get("POD_NAMESPACE", "smart-money")
        prom_url = os.environ.get(
            "PROMETHEUS_URL",
            "http://kube-prometheus-stack-prometheus.monitoring.svc:9090",
        )
        return cls(
            k8s=K8sClient(namespace=ns),
            proxy=ProxyClient(os.environ.get("FAULTPROXY_URL", "http://faultproxy:8100")),
            prom=PrometheusClient(prom_url),
            metrics_api=MetricsApiClient(os.environ.get("METRICS_API_URL", "http://metrics-api")),
            kafka=KafkaClient(os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")),
            redis=RedisClient(),
            namespace=ns,
            s3=S3Client.from_env(),
            cassandra=CassandraClient.from_env(),
            airflow=AirflowClient.from_env(),
            tcp_probe=default_tcp_probe,
        )
