"""Ghép dữ liệu cho các màn hình (Summary, Metric chart, Exchanges, Alerts, Wallet) từ Repository.

Quy ước thời gian: ``as_of`` = giờ của dữ liệu on-chain mới nhất (không phải giờ máy) → khi
ingestion tụt hậu, số liệu vẫn nhất quán và frontend hiện rõ "dữ liệu tới …".
"""

from __future__ import annotations

import statistics
import time
from collections import defaultdict

from smplatform.labels import LabelRegistry
from smplatform.metrics.catalog import BY_ID, METRICS, MetricDef
from smplatform.metrics.core import DAY, HOUR
from smplatform.metrics.signals import classify
from smplatform.serve.repository import Repository

RANGES = {
    "24h": DAY,
    "7d": 7 * DAY,
    "30d": 30 * DAY,
    "90d": 90 * DAY,
    "1y": 365 * DAY,
    "all": 10 * 365 * DAY,
}


def _agg(values: list[float], how: str) -> float | None:
    if not values:
        return None
    if how == "sum":
        return float(sum(values))
    if how == "mean":
        return float(statistics.fmean(values))
    return float(values[-1])  # last


def _pct(now: float | None, before: float | None) -> float | None:
    if now is None or before in (None, 0):
        return None
    return (now - before) / abs(before) * 100


class MetricsService:
    def __init__(self, repo: Repository, labels: LabelRegistry, market_overview=None) -> None:
        self.repo = repo
        self.labels = labels
        self._overview = market_overview  # callable → dict (CoinGecko) hoặc None

    # ---------- chuỗi thời gian ----------
    def as_of(self) -> int:
        latest = self.repo.latest_ts("exchange_netflow") or self.repo.latest_ts("price")
        return (latest or int(time.time())) + HOUR - 1  # hết giờ của điểm mới nhất

    def series(
        self, metric_id: str, entity: str, interval: str, start: int, end: int
    ) -> list[tuple[int, float]]:
        """Chuỗi theo interval; nếu không có điểm 1d lưu sẵn thì gộp từ 1h theo ``agg`` của chỉ
        số.
        """
        m = BY_ID[metric_id]
        pts = self.repo.points(metric_id, entity, interval, start, end)
        if pts or interval != "1d":
            return self._fill(m, pts)
        hourly = self.repo.points(metric_id, entity, "1h", start, end)
        groups: dict[int, list[float]] = defaultdict(list)
        for ts, v in hourly:
            groups[ts - ts % DAY].append(v)
        return self._fill(m, sorted((d, _agg(vs, m.agg)) for d, vs in groups.items()))

    @staticmethod
    def _fill(m: MetricDef, pts: list[tuple[int, float]]) -> list[tuple[int, float]]:
        return [(t, v) for t, v in pts if v is not None]

    def _window(self, m: MetricDef, entity: str, end: int, seconds: int) -> float | None:
        hourly = self.repo.points(m.id, entity, "1h", end - seconds + 1, end)
        if m.id == "exchange_whale_ratio":  # chỉ có theo ngày
            daily = self.repo.points(m.id, entity, "1d", end - seconds - DAY, end)
            return daily[-1][1] if daily else None
        if m.agg == "last":
            if hourly:
                return hourly[-1][1]
            earlier = self.repo.points(m.id, entity, "1h", end - 30 * DAY, end)
            return earlier[-1][1] if earlier else None
        return _agg([v for _, v in hourly], m.agg) if hourly or m.agg == "sum" else None

    def _daily_history(self, m: MetricDef, entity: str, end: int, days: int = 30) -> list[float]:
        start = end - days * DAY
        return [v for _, v in self.series(m.id, entity, "1d", start, end - DAY)]

    def _spark(self, m: MetricDef, entity: str, end: int) -> list[float]:
        start = end - 7 * DAY + 1
        if m.id == "exchange_whale_ratio":
            return [v for _, v in self.repo.points(m.id, entity, "1d", start, end)]
        groups: dict[int, list[float]] = defaultdict(list)
        for ts, v in self.repo.points(m.id, entity, "1h", start, end):
            groups[ts - ts % (6 * HOUR)].append(v)
        return [round(_agg(groups[k], m.agg), 6) for k in sorted(groups)]

    # ---------- màn hình ----------
    def overview(self) -> dict:
        end = self.as_of()
        price_now = self._window(BY_ID["price"], "all", end, HOUR)
        price_24h = self._window(BY_ID["price"], "all", end - DAY, HOUR)
        price_7d = self._window(BY_ID["price"], "all", end - 7 * DAY, HOUR)
        data = {
            "asset": "ETH",
            "name": "Ethereum",
            "price_usd": price_now,
            "change_24h_pct": _pct(price_now, price_24h),
            "change_7d_pct": _pct(price_now, price_7d),
            "volume_24h_usd": _agg(
                [v for _, v in self.repo.points("volume", "all", "1h", end - DAY + 1, end)], "sum"
            ),
            "market_cap_usd": None,
            "circulating_supply": None,
            "source": "binance",
        }
        if self._overview is not None:
            try:
                live = self._overview()
                data.update({k: v for k, v in live.items() if v is not None})
            except (
                Exception
            ):  # CoinGecko lỗi / rate limit → giữ số Binance (degrade, không sập trang)
                data["source"] = "binance (coingecko không phản hồi)"
        data["data_as_of"] = end
        return data

    def metric_row(self, m: MetricDef, entity: str = "all") -> dict:
        end = self.as_of()
        value = self._window(m, entity, end, DAY)
        prev = self._window(m, entity, end - DAY, DAY)
        week_ago = self._window(m, entity, end - 7 * DAY, DAY)
        history = self._daily_history(m, entity, end)
        signal = classify(m.id, value, history, _pct(value, week_ago))
        row = {
            **m.to_dict(),
            "entity": entity,
            "value": value,
            "change_24h_pct": _pct(value, prev),
            "spark_7d": self._spark(m, entity, end),
            "status": signal.status,
            "status_reason": signal.reason,
        }
        if m.id == "exchange_reserve":
            row["relative"] = bool(getattr(self.repo, "reserve_relative", False))
        return row

    def summary(self) -> dict:
        rows = [self.metric_row(m) for m in METRICS if m.id != "price"]
        featured = {
            group: [
                {
                    k: r.get(k)
                    for k in (
                        "id",
                        "name",
                        "value",
                        "unit",
                        "status",
                        "status_reason",
                        "description",
                        "relative",
                    )
                }
                for r in rows
                if r["featured"] == group
            ]
            for group in ("onchain", "futures")
        }
        trending = sorted(rows, key=lambda r: abs(r["change_24h_pct"] or 0), reverse=True)
        return {"as_of": self.as_of(), "featured": featured, "metrics": trending}

    def metric_chart(
        self, metric_id: str, entity: str, interval: str, range_: str, with_price: bool
    ) -> dict:
        m = BY_ID[metric_id]
        end = self.as_of()
        start = end - RANGES[range_] + 1
        data = {
            "metric": m.to_dict(),
            "entity": entity,
            "interval": interval,
            "range": range_,
            "points": self.series(metric_id, entity, interval, start, end),
            "entities": ["all", *self.repo.entities(metric_id)] if m.entity_kind else ["all"],
            "relative": metric_id == "exchange_reserve"
            and bool(getattr(self.repo, "reserve_relative", False)),
        }
        if with_price and metric_id != "price":
            data["price"] = self.series("price", "all", interval, start, end)
        return data

    def exchanges(self) -> dict:
        end = self.as_of()
        rows = []
        for ex in self.repo.entities("exchange_netflow"):
            reserve = self._window(BY_ID["exchange_reserve"], ex, end, DAY)
            reserve_7d = self._window(BY_ID["exchange_reserve"], ex, end - 7 * DAY, DAY)
            rows.append(
                {
                    "entity": ex,
                    "wallets": len(self.labels.addresses_of(ex)),
                    "reserve": reserve,
                    "reserve_change_7d": (reserve - reserve_7d)
                    if reserve is not None and reserve_7d is not None
                    else None,
                    "netflow_24h": self._window(BY_ID["exchange_netflow"], ex, end, DAY),
                    "inflow_24h": self._window(BY_ID["exchange_inflow"], ex, end, DAY),
                    "outflow_24h": self._window(BY_ID["exchange_outflow"], ex, end, DAY),
                }
            )
        rows.sort(
            key=lambda r: -abs(r["inflow_24h"] or 0) - abs(r["outflow_24h"] or 0)
        )  # theo hoạt động 24h
        # Ma trận netflow ngày × sàn (pivot) cho biểu đồ cột chồng 30 ngày
        start = end - 30 * DAY + 1
        days = sorted(
            {
                t
                for r in rows
                for t, _ in self.series("exchange_netflow", r["entity"], "1d", start, end)
            }
        )
        matrix = {
            r["entity"]: dict(self.series("exchange_netflow", r["entity"], "1d", start, end))
            for r in rows
        }
        return {
            "as_of": end,
            "reserve_relative": bool(getattr(self.repo, "reserve_relative", False)),
            "rows": rows,
            "netflow_by_day": {
                "days": days,
                "series": {e: [s.get(d, 0.0) for d in days] for e, s in matrix.items()},
            },
        }

    def funds(self, window: str = "7d", selected: list[str] | None = None) -> dict:
        """Bảng quỹ / market maker + ma trận netflow ngày × quỹ (lọc theo danh sách quỹ chọn)."""
        end = self.as_of()
        seconds = RANGES[window]
        all_funds = self.labels.entities("FUND_MM")
        active = set(self.repo.entities("fund_netflow"))
        rows = []
        for fund in all_funds:
            if selected and fund not in selected:
                continue

            def total(metric: str, f: str = fund) -> float:
                return float(
                    sum(v for _, v in self.repo.points(metric, f, "1h", end - seconds + 1, end))
                )

            inflow, outflow = total("fund_inflow"), total("fund_outflow")
            rows.append(
                {
                    "entity": fund,
                    "wallets": len(self.labels.addresses_of(fund)),
                    "active": fund in active,
                    "inflow": inflow,
                    "outflow": outflow,
                    "netflow": inflow - outflow,
                    "to_exchange": total("fund_to_exchange"),
                }
            )
        rows.sort(key=lambda r: -(r["inflow"] + r["outflow"]))
        start = end - max(seconds, 30 * DAY) + 1
        shown = [r["entity"] for r in rows if r["inflow"] or r["outflow"]][:12]
        series = {f: dict(self.series("fund_netflow", f, "1d", start, end)) for f in shown}
        days = sorted({d for s_ in series.values() for d in s_})
        wallets = [
            w
            for f in (selected or [])
            for a in self.labels.addresses_of(f)
            if (w := (self.repo.wallet(a) or {}).get("profile"))
        ]
        return {
            "as_of": end,
            "window": window,
            "funds": all_funds,
            "rows": rows,
            "netflow_by_day": {
                "days": days,
                "series": {f: [s_.get(d, 0.0) for d in days] for f, s_ in series.items()},
            },
            "wallets": sorted(wallets, key=lambda w: -(w["in_usd"] + w["out_usd"])),
        }

    def whales(self, entity_type: str | None, limit: int) -> list[dict]:
        """Ví có khối lượng lớn nhất (USD vào + ra) — mặc định mọi loại, kể cả ví chưa gắn nhãn."""
        return self.repo.top_wallets(limit, entity_type)

    def alerts(self, limit: int, before: int | None) -> dict:
        items = self.repo.alerts(limit, before)
        top: dict[str, dict] = {}
        for a in self.repo.alerts(500):
            t = top.setdefault(
                a["from_entity"], {"entity": a["from_entity"], "alerts": 0, "value_usd": 0.0}
            )
            t["alerts"] += 1
            t["value_usd"] += a["value_usd"]
        return {
            "items": items,
            "top_entities": sorted(top.values(), key=lambda t: -t["value_usd"])[:10],
        }

    def wallet(self, address: str) -> dict:
        address = address.lower()
        label = self.labels.get(address)
        data = self.repo.wallet(address) or {"profile": None, "daily": [], "counterparties": []}
        data["label"] = {
            "entity_name": label.entity_name or None,
            "entity_type": label.entity_type,
            "source_tag": label.source_tag or None,
        }
        data["recent_transfers"] = self.repo.wallet_transfers(address, 50)
        return data

    def search(self, q: str) -> list[dict]:
        hits = [
            {
                "address": lb.address,
                "entity_name": lb.entity_name,
                "entity_type": lb.entity_type,
                "source_tag": lb.source_tag,
            }
            for lb in self.labels.search(q)
        ]
        q = q.strip().lower()
        if q.startswith("0x") and len(q) == 42 and not any(h["address"] == q for h in hits):
            hits.insert(
                0, {"address": q, "entity_name": "", "entity_type": "UNKNOWN", "source_tag": ""}
            )
        return hits
