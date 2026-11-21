from __future__ import annotations

import datetime as dt
import os
from collections.abc import Iterable

from smplatform.serving.lambda_view import merge_alerts

# Replay dữ liệu cũ (simulator) có thể nằm cách đồng hồ hệ thống vài tháng.
LATEST_LOOKBACK_MONTHS = int(os.environ.get("LATEST_LOOKBACK_MONTHS", "12"))


def partition_bucket(interval: str, ts: int) -> str:
    d = dt.datetime.fromtimestamp(ts, dt.UTC)
    if interval == "1d":
        return f"{d:%Y}"
    if interval == "1h":
        return f"{d:%Y-%m}"
    return f"{d:%Y-%m-%d}"


def buckets_between(interval: str, start: int, end: int) -> list[str]:
    step = {"1d": 86400 * 28, "1h": 86400, "1m": 3600}.get(interval, 86400)
    out: list[str] = []
    ts = start
    while ts <= end:
        b = partition_bucket(interval, ts)
        if not out or out[-1] != b:
            out.append(b)
        ts += step
    last = partition_bucket(interval, end)
    if last not in out:
        out.append(last)
    return out


class CassandraRepository:
    reserve_relative = os.environ.get("RESERVE_BASELINE", "") == ""

    def __init__(
        self,
        hosts: Iterable[str],
        keyspace: str = "smart_money",
        username: str = "",
        password: str = "",
    ) -> None:
        from cassandra import ConsistencyLevel
        from cassandra.auth import PlainTextAuthProvider
        from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
        from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy

        profile = ExecutionProfile(
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
            consistency_level=ConsistencyLevel.LOCAL_QUORUM,
            request_timeout=5,
        )
        auth = PlainTextAuthProvider(username, password) if username else None
        self._cluster = Cluster(
            list(hosts), auth_provider=auth, execution_profiles={EXEC_PROFILE_DEFAULT: profile}
        )
        self._s = self._cluster.connect(keyspace)
        self._q_points = self._s.prepare(
            "SELECT ts, value FROM metric_points WHERE metric=? AND entity=? AND interval=? AND "
            "bucket=? "
            "AND ts >= ? AND ts <= ?"
        )
        self._q_entities = self._s.prepare("SELECT entity FROM metric_entities WHERE metric=?")
        self._q_alerts = self._s.prepare("SELECT * FROM alerts WHERE day=? LIMIT ?")
        # Lambda D1: bản đã chốt của luồng Batching. Schema cũ chưa có bảng ⇒ chỉ đọc provisional.
        try:
            self._q_alerts_final = self._s.prepare("SELECT * FROM alerts_final WHERE day=?")
            self._q_watermark = self._s.prepare(
                "SELECT through_ts FROM finalization_watermark WHERE stream='alerts'"
            )
        except Exception:  # noqa: BLE001 — InvalidRequest khi bảng chưa tồn tại
            self._q_alerts_final = self._q_watermark = None
        self._q_profile = self._s.prepare("SELECT * FROM wallet_profile WHERE address=?")
        self._q_daily = self._s.prepare("SELECT * FROM wallet_daily WHERE address=? LIMIT 120")
        self._q_cps = self._s.prepare("SELECT * FROM wallet_counterparties WHERE address=?")
        self._q_wt = self._s.prepare(
            "SELECT * FROM wallet_transfers WHERE address=? AND month=? LIMIT ?"
        )
        self._q_latest = self._s.prepare(
            "SELECT ts FROM metric_points WHERE metric=? AND entity='all' AND interval='1h' AND "
            "bucket=? LIMIT 1"
        )

    @staticmethod
    def _ts(value) -> int:
        return int(value.replace(tzinfo=dt.UTC).timestamp())

    @staticmethod
    def _dt(ts: int) -> dt.datetime:
        return dt.datetime.fromtimestamp(ts, dt.UTC)

    def points(
        self, metric: str, entity: str, interval: str, start: int, end: int
    ) -> list[tuple[int, float]]:
        rows: list[tuple[int, float]] = []
        for b in buckets_between(interval, start, end):
            for r in self._s.execute(
                self._q_points, (metric, entity, interval, b, self._dt(start), self._dt(end))
            ):
                rows.append((self._ts(r.ts), r.value))
        return sorted(rows)

    def entities(self, metric: str) -> list[str]:
        return sorted(
            r.entity for r in self._s.execute(self._q_entities, (metric,)) if r.entity != "all"
        )

    def alerts(self, limit: int = 50, before: int | None = None) -> list[dict]:
        out: list[dict] = []
        day = (
            dt.datetime.fromtimestamp(before, dt.UTC).date()
            if before
            else dt.datetime.now(dt.UTC).date()
        )
        for _ in range(60):
            provisional = self._day_rows(self._q_alerts, (day, limit))
            final = (
                self._day_rows(self._q_alerts_final, (day,))
                if self._q_alerts_final is not None
                else []
            )
            for row in merge_alerts(provisional, final):
                if before is None or row["ts"] < before:
                    out.append(row)
            if len(out) >= limit:
                break
            day -= dt.timedelta(days=1)
        return out[:limit]

    def _day_rows(self, query, params: tuple) -> list[dict]:
        rows = []
        for r in self._s.execute(query, params):
            row = {**r._asdict(), "ts": self._ts(r.ts), "day": str(r.day)}
            if row.get("finalized_at") is not None:
                row["finalized_at"] = self._ts(row["finalized_at"])
            rows.append(row)
        return rows

    def finalized_through(self) -> int | None:
        if self._q_watermark is None:
            return None
        row = self._s.execute(self._q_watermark).one()
        return None if row is None or row.through_ts is None else self._ts(row.through_ts)

    def wallet(self, address: str) -> dict | None:
        p = self._s.execute(self._q_profile, (address.lower(),)).one()
        if p is None:
            return None
        profile = p._asdict()
        for k in ("first_seen", "last_seen", "updated_at"):
            if profile.get(k) is not None:
                profile[k] = self._ts(profile[k])
        profile["in_amount"] = dict(profile.get("in_amount") or {})
        profile["out_amount"] = dict(profile.get("out_amount") or {})
        profile["net_usd"] = (profile.get("in_usd") or 0) - (profile.get("out_usd") or 0)
        daily = [
            {
                "ts": int(dt.datetime.combine(r.day.date(), dt.time(), dt.UTC).timestamp()),
                "in_usd": r.in_usd,
                "out_usd": r.out_usd,
                "in_eth": r.in_eth,
                "out_eth": r.out_eth,
            }
            for r in self._s.execute(self._q_daily, (address.lower(),))
        ]
        cps = [r._asdict() for r in self._s.execute(self._q_cps, (address.lower(),))]
        return {
            "profile": profile,
            "daily": sorted(daily, key=lambda d: d["ts"]),
            "counterparties": cps,
        }

    def wallet_transfers(
        self, address: str, limit: int = 50, before: int | None = None
    ) -> list[dict]:
        out: list[dict] = []
        month = dt.datetime.fromtimestamp(
            before or dt.datetime.now(dt.UTC).timestamp(), dt.UTC
        ).replace(day=1)
        for _ in range(12):
            for r in self._s.execute(self._q_wt, (address.lower(), f"{month:%Y-%m}", limit)):
                ts = self._ts(r.ts)
                if before is None or ts < before:
                    out.append({**r._asdict(), "ts": ts})
            if len(out) >= limit:
                break
            month = (month - dt.timedelta(days=1)).replace(day=1)
        return out[:limit]

    def top_wallets(self, limit: int = 50, entity_type: str | None = None) -> list[dict]:
        rows = []
        for r in self._s.execute("SELECT * FROM wallet_profile"):
            if entity_type is None or r.entity_type == entity_type:
                p = r._asdict()
                p["first_seen"], p["last_seen"] = self._ts(r.first_seen), self._ts(r.last_seen)
                p["in_amount"], p["out_amount"] = dict(r.in_amount or {}), dict(r.out_amount or {})
                p["net_usd"] = (r.in_usd or 0) - (r.out_usd or 0)
                p.pop("updated_at", None)
                rows.append(p)
        return sorted(rows, key=lambda p: -((p["in_usd"] or 0) + (p["out_usd"] or 0)))[:limit]

    def latest_ts(self, metric: str = "exchange_netflow") -> int | None:
        now = int(dt.datetime.now(dt.UTC).timestamp())
        for months_back in range(LATEST_LOOKBACK_MONTHS):
            b = partition_bucket("1h", now - months_back * 31 * 86400)
            row = self._s.execute(self._q_latest, (metric, b)).one()
            if row:
                return self._ts(row.ts)
        return None
