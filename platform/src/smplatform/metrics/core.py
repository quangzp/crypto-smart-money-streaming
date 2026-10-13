"""Công thức tham chiếu (Python thuần) cho mọi chỉ số on-chain.

Vai trò:
1. **Đặc tả**: Spark streaming/batch phải ra cùng kết quả (kiểm chéo stream ↔ batch ↔ reference).
2. **Chế độ demo**: API chạy trên laptop không cần cluster (``serve/demo.py``).
3. **Unit test** với ground truth synthetic của simulator.

Quy ước dòng tiền (giống CryptoQuant):
- Inflow sàn X  = transfer tới ví của X từ ví KHÔNG thuộc X (loại chuyển nội bộ hot↔cold của X)
- Outflow sàn X = transfer từ ví của X tới ví KHÔNG thuộc X
- ``all`` = cộng mọi sàn (chuyển sàn A → sàn B tính outflow A và inflow B, netflow tổng triệt tiêu)
- Quỹ (FUND_MM) tính tương tự với ``fund_*``
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

import yaml

from smplatform.labels import LabelRegistry

HOUR, DAY = 3600, 86400
INTERVAL_SECONDS = {"1h": HOUR, "1d": DAY}
ALERT_THRESHOLD_USD = 1_000_000.0
CRITICAL_USD = 10_000_000.0
WHALE_TOP_N = 10

Points = dict[tuple[str, str, str], dict[int, float]]  # (metric, entity, interval) → {ts: value}


@dataclass(frozen=True)
class Enriched:
    tx_hash: str
    log_index: int
    block_number: int
    ts: int
    from_address: str
    to_address: str
    token: str
    amount: float
    value_usd: float
    from_entity: str
    from_type: str
    to_entity: str
    to_type: str

    @property
    def key(self) -> str:
        return f"{self.tx_hash}:{self.log_index}"


def enrich(transfers: Iterable[dict], labels: LabelRegistry) -> list[Enriched]:
    """Transfer v1 (dict) → Enriched, dedup theo (tx_hash, log_index), sắp theo thời gian."""
    seen: dict[str, Enriched] = {}
    for t in transfers:
        f, to = labels.get(t["from_address"]), labels.get(t["to_address"])
        e = Enriched(
            tx_hash=t["tx_hash"],
            log_index=int(t["log_index"]),
            block_number=int(t["block_number"]),
            ts=int(t["block_time"]),
            from_address=t["from_address"],
            to_address=t["to_address"],
            token=t["token_symbol"],
            amount=float(t["amount"]),
            value_usd=float(t["value_usd"]),
            from_entity=f.entity_name,
            from_type=f.entity_type,
            to_entity=to.entity_name,
            to_type=to.entity_type,
        )
        seen.setdefault(e.key, e)
    return sorted(seen.values(), key=lambda e: (e.ts, e.block_number, e.log_index))


def bucket(ts: int, interval: str) -> int:
    size = INTERVAL_SECONDS[interval]
    return ts - ts % size


def flow_legs(e: Enriched, entity_type: str) -> Iterator[tuple[str, str, float]]:
    """(entity, 'in'|'out', amount) của một transfer đối với loại thực thể (CEX | FUND_MM)."""
    internal = e.from_entity == e.to_entity and e.from_entity != ""
    if internal:
        return
    if e.to_type == entity_type:
        yield e.to_entity, "in", e.amount
    if e.from_type == entity_type:
        yield e.from_entity, "out", e.amount


def is_whale_alert(e: Enriched, threshold: float = ALERT_THRESHOLD_USD) -> bool:
    return (
        e.from_type == "FUND_MM"
        and e.to_type == "CEX"
        and e.value_usd >= threshold
        and e.from_entity != e.to_entity
    )


def alert_record(e: Enriched) -> dict:
    return {
        "ts": e.ts,
        "tx_hash": e.tx_hash,
        "log_index": e.log_index,
        "token": e.token,
        "from_address": e.from_address,
        "from_entity": e.from_entity,
        "to_address": e.to_address,
        "to_entity": e.to_entity,
        "amount": e.amount,
        "value_usd": e.value_usd,
        "severity": "CRITICAL" if e.value_usd >= CRITICAL_USD else "HIGH",
    }


def load_baselines(path: str | Path | None = None) -> dict[str, float]:
    """Số dư ETH nền của từng sàn tại thời điểm bắt đầu theo dõi
    (``config/exchange_baseline.yaml``).

    Không có file → reserve là TƯƠNG ĐỐI (Δ kể từ đầu kỳ). Số nền phải lấy từ số dư thật
    (vd Etherscan ``balancemulti`` tại block bắt đầu backfill) — không tự suy đoán.
    """
    path = (
        Path(path)
        if path
        else Path(__file__).resolve().parents[4] / "config" / "exchange_baseline.yaml"
    )
    if not path.exists():
        return {}
    doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return {k: float(v) for k, v in (doc.get("eth_balance") or {}).items()}


def compute_points(
    events: list[Enriched], token: str = "ETH", baselines: dict[str, float] | None = None
) -> Points:
    """Mọi chỉ số on-chain theo 1h và 1d, cho ``all`` và từng sàn/quỹ."""
    baselines = baselines or {}
    pts: Points = defaultdict(lambda: defaultdict(float))
    inflow_tx: dict[tuple[str, int], list[float]] = defaultdict(list)  # (sàn, ngày) → các khoản nạp

    for e in events:
        if e.token != token:
            continue
        for interval in INTERVAL_SECONDS:
            b = bucket(e.ts, interval)
            for entity_type, prefix in (("CEX", "exchange"), ("FUND_MM", "fund")):
                for entity, side, amount in flow_legs(e, entity_type):
                    for ent in (entity, "all"):
                        pts[(f"{prefix}_{side}flow", ent, interval)][b] += amount
                        sign = amount if side == "in" else -amount
                        pts[(f"{prefix}_netflow", ent, interval)][b] += sign
            if e.from_type == "FUND_MM" and e.to_type == "CEX" and e.from_entity != e.to_entity:
                for ent in (e.from_entity, "all"):
                    pts[("fund_to_exchange", ent, interval)][b] += e.amount
            if is_whale_alert(e):
                pts[("whale_alerts", "all", interval)][b] += 1
        for entity, side, amount in flow_legs(e, "CEX"):
            if side == "in":
                day = bucket(e.ts, "1d")
                inflow_tx[(entity, day)].append(amount)
                inflow_tx[("all", day)].append(amount)

    # Reserve = cộng dồn netflow theo thời gian (window cumulative — Spark:
    # rowsBetween(unboundedPreceding, 0))
    for (metric, entity, interval), series in list(pts.items()):
        if metric != "exchange_netflow":
            continue
        running = sum(baselines.values()) if entity == "all" else baselines.get(entity, 0.0)
        reserve = pts[("exchange_reserve", entity, interval)]
        for ts in sorted(series):
            running += series[ts]
            reserve[ts] = running

    # Whale ratio = top-10 khoản nạp / tổng inflow trong ngày (Spark: row_number() over
    # (partition by ngày))
    for (entity, day), amounts in inflow_tx.items():
        total = sum(amounts)
        if total > 0:
            top = sum(sorted(amounts, reverse=True)[:WHALE_TOP_N])
            pts[("exchange_whale_ratio", entity, "1d")][day] = top / total

    return {k: dict(v) for k, v in pts.items()}


def alerts(events: list[Enriched]) -> list[dict]:
    return sorted((alert_record(e) for e in events if is_whale_alert(e)), key=lambda a: -a["ts"])


@dataclass
class WalletView:
    address: str
    profile: dict
    daily: list[dict]
    counterparties: list[dict]
    transfers: list[dict]


def wallet_views(
    events: list[Enriched], labels: LabelRegistry, recent: int = 200
) -> dict[str, WalletView]:
    """Hồ sơ ví (kiểu "check ví"): nhãn, tổng vào/ra theo token, dòng tiền theo ngày, đối tác lớn
    nhất.
    """
    by_addr: dict[str, list[tuple[str, Enriched]]] = defaultdict(list)
    for e in events:
        by_addr[e.from_address].append(("out", e))
        by_addr[e.to_address].append(("in", e))

    views: dict[str, WalletView] = {}
    for address, legs in by_addr.items():
        label = labels.get(
            address
        )  # ví lạ (UNKNOWN) vẫn có hồ sơ: tra được mọi giao dịch với ví seed
        in_amt: dict[str, float] = defaultdict(float)
        out_amt: dict[str, float] = defaultdict(float)
        in_usd = out_usd = 0.0
        daily: dict[int, dict] = {}
        cps: dict[str, dict] = {}
        for side, e in legs:
            usd = e.value_usd
            if side == "in":
                in_amt[e.token] += e.amount
                in_usd += usd
                other, other_entity, other_type = e.from_address, e.from_entity, e.from_type
            else:
                out_amt[e.token] += e.amount
                out_usd += usd
                other, other_entity, other_type = e.to_address, e.to_entity, e.to_type
            d = daily.setdefault(
                bucket(e.ts, "1d"), {"in_usd": 0.0, "out_usd": 0.0, "in_eth": 0.0, "out_eth": 0.0}
            )
            d[f"{side}_usd"] += usd
            if e.token == "ETH":
                d[f"{side}_eth"] += e.amount
            cp = cps.setdefault(
                other,
                {
                    "address": other,
                    "entity_name": other_entity,
                    "entity_type": other_type,
                    "tx_count": 0,
                    "volume_usd": 0.0,
                },
            )
            cp["tx_count"] += 1
            cp["volume_usd"] += usd
        ts_all = [e.ts for _, e in legs]
        recent_legs = sorted(legs, key=lambda x: -x[1].ts)[:recent]
        views[address] = WalletView(
            address=address,
            profile={
                "address": address,
                "entity_name": label.entity_name,
                "entity_type": label.entity_type,
                "source_tag": label.source_tag,
                "first_seen": min(ts_all),
                "last_seen": max(ts_all),
                "tx_count": len(legs),
                "in_amount": dict(in_amt),
                "out_amount": dict(out_amt),
                "in_usd": in_usd,
                "out_usd": out_usd,
                "net_usd": in_usd - out_usd,
            },
            daily=[{"ts": ts, **v} for ts, v in sorted(daily.items())],
            counterparties=sorted(cps.values(), key=lambda c: -c["volume_usd"])[:20],
            transfers=[_leg_record(side, e) for side, e in recent_legs],
        )
    return views


def _leg_record(side: str, e: Enriched) -> dict:
    out = side == "out"
    return {
        "ts": e.ts,
        "tx_hash": e.tx_hash,
        "log_index": e.log_index,
        "direction": side,
        "counterparty": e.to_address if out else e.from_address,
        "counterparty_entity": e.to_entity if out else e.from_entity,
        "counterparty_type": e.to_type if out else e.from_type,
        "token": e.token,
        "amount": e.amount,
        "value_usd": e.value_usd,
    }
