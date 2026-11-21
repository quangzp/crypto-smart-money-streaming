"""Kho phục vụ Cassandra phía luồng Batching (Lambda, ``tasks/fault-tolerance-plan.md`` D1).

Bảng (``platform/src/smplatform/serving/repositories/schema.cql``):

- ``alerts`` — luồng Real-time ghi (``provisional``); batch chỉ **đọc** để đối soát.
- ``alerts_final`` — batch ghi ``final`` / ``retracted``, khóa giống ``alerts``.
- ``finalization_watermark`` — dấu commit: dữ liệu tới ``through_ts`` đã chốt.

``MemoryServingStore`` cùng giao diện, dùng cho test và chạy không có Cassandra.
"""

from __future__ import annotations

import datetime as dt
import os
from collections.abc import Iterable, Sequence
from typing import Protocol

FINAL_COLUMNS = (
    "day",
    "ts",
    "tx_hash",
    "log_index",
    "token",
    "from_address",
    "from_entity",
    "to_address",
    "to_entity",
    "amount",
    "value_usd",
    "severity",
    "signal_state",
    "retract_reason",
    "detection_rule",
    "provisional_severity",
    "run_id",
    "finalized_at",
)
WATERMARK_STREAM = "alerts"


def alert_id(row: dict) -> str:
    return f"{row['tx_hash']}:{row['log_index']}"


def days_between(start_ts: int, end_ts: int) -> list[dt.date]:
    """Các ngày UTC từ ``start_ts`` tới ``end_ts`` (gồm cả hai đầu) — partition ``day``."""
    first = dt.datetime.fromtimestamp(start_ts, dt.UTC).date()
    last = dt.datetime.fromtimestamp(end_ts, dt.UTC).date()
    return [first + dt.timedelta(days=i) for i in range((last - first).days + 1)]


class ServingStore(Protocol):
    def provisional_alerts(self, days: Iterable[dt.date]) -> list[dict]: ...
    def final_alerts(self, days: Iterable[dt.date]) -> list[dict]: ...
    def upsert_final(self, rows: Sequence[dict]) -> int: ...
    def set_watermark(self, through_ts: int, run_id: str) -> None: ...
    def watermark(self) -> dict | None: ...


class MemoryServingStore:
    """Cài đặt trong bộ nhớ — cùng ngữ nghĩa upsert theo khóa (day, ts, tx_hash, log_index)."""

    def __init__(self, provisional: Iterable[dict] = ()) -> None:
        self.provisional = {self._key(r): dict(r) for r in provisional}
        self.final: dict[tuple, dict] = {}
        self._watermark: dict | None = None

    @staticmethod
    def _key(row: dict) -> tuple:
        return (str(row["day"]), int(row["ts"]), row["tx_hash"], int(row["log_index"]))

    def provisional_alerts(self, days: Iterable[dt.date]) -> list[dict]:
        wanted = {str(d) for d in days}
        return [dict(r) for k, r in self.provisional.items() if k[0] in wanted]

    def final_alerts(self, days: Iterable[dt.date]) -> list[dict]:
        wanted = {str(d) for d in days}
        return [dict(r) for k, r in self.final.items() if k[0] in wanted]

    def upsert_final(self, rows: Sequence[dict]) -> int:
        for row in rows:
            self.final[self._key(row)] = dict(row)
        return len(rows)

    def set_watermark(self, through_ts: int, run_id: str) -> None:
        self._watermark = {"through_ts": through_ts, "run_id": run_id}

    def watermark(self) -> dict | None:
        return self._watermark


class CassandraServingStore:
    """Ghi/đọc qua cassandra-driver, ``LOCAL_QUORUM`` (RF=3 trên K8s ⇒ chịu mất 1 node)."""

    def __init__(
        self,
        hosts: Iterable[str],
        keyspace: str = "smart_money",
        username: str = "",
        password: str = "",
        port: int = 9042,
    ) -> None:
        from cassandra import ConsistencyLevel
        from cassandra.auth import PlainTextAuthProvider
        from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
        from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy

        profile = ExecutionProfile(
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
            consistency_level=ConsistencyLevel.LOCAL_QUORUM,
            request_timeout=30,
        )
        auth = PlainTextAuthProvider(username, password) if username else None
        self._cluster = Cluster(
            list(hosts),
            port=port,
            auth_provider=auth,
            execution_profiles={EXEC_PROFILE_DEFAULT: profile},
        )
        self._s = self._cluster.connect(keyspace)
        self._q_prov = self._s.prepare("SELECT * FROM alerts WHERE day = ?")
        self._q_final = self._s.prepare("SELECT * FROM alerts_final WHERE day = ?")
        cols = ", ".join(f'"{c}"' if c == "token" else c for c in FINAL_COLUMNS)
        marks = ", ".join("?" for _ in FINAL_COLUMNS)
        self._q_upsert = self._s.prepare(f"INSERT INTO alerts_final ({cols}) VALUES ({marks})")
        self._q_set_wm = self._s.prepare(
            "INSERT INTO finalization_watermark (stream, through_ts, run_id, updated_at)"
            " VALUES (?, ?, ?, ?)"
        )
        self._q_get_wm = self._s.prepare(
            "SELECT through_ts, run_id FROM finalization_watermark WHERE stream = ?"
        )

    @classmethod
    def from_env(cls) -> CassandraServingStore:
        hosts = os.environ.get("CASSANDRA_HOSTS", "localhost").split(",")
        return cls(
            [h.strip() for h in hosts if h.strip()],
            keyspace=os.environ.get("CASSANDRA_KEYSPACE", "smart_money"),
            username=os.environ.get("CASSANDRA_USER", ""),
            password=os.environ.get("CASSANDRA_PASSWORD", ""),
            port=int(os.environ.get("CASSANDRA_PORT", "9042")),
        )

    def close(self) -> None:
        self._cluster.shutdown()

    @staticmethod
    def _epoch(value: dt.datetime | None) -> int | None:
        return None if value is None else int(value.replace(tzinfo=dt.UTC).timestamp())

    def _rows(self, query, days: Iterable[dt.date]) -> list[dict]:
        out: list[dict] = []
        for day in days:
            for r in self._s.execute(query, (day,)):
                row = r._asdict()
                row["ts"] = self._epoch(row["ts"])
                row["day"] = str(row["day"])
                if "finalized_at" in row:
                    row["finalized_at"] = self._epoch(row["finalized_at"])
                out.append(row)
        return out

    def provisional_alerts(self, days: Iterable[dt.date]) -> list[dict]:
        return self._rows(self._q_prov, days)

    def final_alerts(self, days: Iterable[dt.date]) -> list[dict]:
        return self._rows(self._q_final, days)

    def upsert_final(self, rows: Sequence[dict]) -> int:
        from cassandra.concurrent import execute_concurrent_with_args

        params = []
        for row in rows:
            values = dict(row)
            values["day"] = dt.date.fromisoformat(str(values["day"]))
            values["ts"] = dt.datetime.fromtimestamp(int(values["ts"]), dt.UTC)
            values["finalized_at"] = dt.datetime.fromtimestamp(int(values["finalized_at"]), dt.UTC)
            params.append(tuple(values[c] for c in FINAL_COLUMNS))
        results = execute_concurrent_with_args(
            self._s, self._q_upsert, params, concurrency=32, raise_on_first_error=False
        )
        failed = [r.result_or_exc for r in results if not r.success]
        if failed:
            raise RuntimeError(f"ghi alerts_final lỗi {len(failed)}/{len(params)}: {failed[0]!r}")
        return len(params)

    def set_watermark(self, through_ts: int, run_id: str) -> None:
        now = dt.datetime.now(dt.UTC)
        through = dt.datetime.fromtimestamp(through_ts, dt.UTC)
        self._s.execute(self._q_set_wm, (WATERMARK_STREAM, through, run_id, now))

    def watermark(self) -> dict | None:
        row = self._s.execute(self._q_get_wm, (WATERMARK_STREAM,)).one()
        if row is None:
            return None
        return {"through_ts": self._epoch(row.through_ts), "run_id": row.run_id}
