from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass

from smplatform.core.labels import Label, LabelRegistry
from smplatform.infra.config import alert_bands

HOUR, DAY = 3600, 86400
INTERVAL_SECONDS = {"1h": HOUR, "1d": DAY}
# Ngưỡng alert đọc từ config/gold.yaml, chung với luồng Batching (D2, AD8-2: CRITICAL ≥ $5M)
ALERT_THRESHOLD_USD, CRITICAL_USD = alert_bands()
WHALE_TOP_N = 10
DEPOSIT_SHARE = 0.9
DEPOSIT_MIN_USD = 1_000.0
DEPOSIT_TAG = "deposit-inferred"
CEX_DEPOSIT = "CEX_DEPOSIT"
EXCHANGE_TYPES = ("CEX", CEX_DEPOSIT)

Points = dict[tuple[str, str, str], dict[int, float]]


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


def infer_deposit_labels(transfers: Iterable[dict], labels: LabelRegistry) -> list[Label]:
    out_total: dict[str, float] = defaultdict(float)
    to_cex: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    seen: set[tuple[str, int]] = set()
    for t in transfers:
        key = (t["tx_hash"], int(t["log_index"]))
        if key in seen:
            continue
        seen.add(key)
        src = t["from_address"]
        if labels.get(src).known:
            continue
        value = float(t["value_usd"])
        out_total[src] += value
        dst = labels.get(t["to_address"])
        if dst.entity_type == "CEX":
            to_cex[src][dst.entity_name] += value
    return [
        Label(src, entity, CEX_DEPOSIT, DEPOSIT_TAG)
        for src, per in to_cex.items()
        if len(per) == 1
        for entity, value in per.items()
        if value >= DEPOSIT_MIN_USD and value >= DEPOSIT_SHARE * out_total[src]
    ]


def bucket(ts: int, interval: str) -> int:
    size = INTERVAL_SECONDS[interval]
    return ts - ts % size


def flow_legs(e: Enriched, entity_type: str) -> Iterator[tuple[str, str, float]]:
    internal = e.from_entity == e.to_entity and e.from_entity != ""
    sweep = entity_type == "CEX" and e.from_type == CEX_DEPOSIT
    if e.to_type == entity_type and (not internal or sweep):
        yield e.to_entity, "in", e.amount
    if e.from_type == entity_type and not internal:
        yield e.from_entity, "out", e.amount


def is_whale_alert(e: Enriched, threshold: float = ALERT_THRESHOLD_USD) -> bool:
    return (
        e.from_type == "FUND_MM"
        and e.to_type in EXCHANGE_TYPES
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


def compute_points(
    events: list[Enriched], token: str = "ETH", baselines: dict[str, float] | None = None
) -> Points:
    baselines = baselines or {}
    pts: Points = defaultdict(lambda: defaultdict(float))
    inflow_tx: dict[tuple[str, int], list[float]] = defaultdict(list)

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
            if (
                e.from_type == "FUND_MM"
                and e.to_type in EXCHANGE_TYPES
                and e.from_entity != e.to_entity
            ):
                for ent in (e.from_entity, "all"):
                    pts[("fund_to_exchange", ent, interval)][b] += e.amount
            if is_whale_alert(e):
                pts[("whale_alerts", "all", interval)][b] += 1
        for entity, side, amount in flow_legs(e, "CEX"):
            if side == "in":
                day = bucket(e.ts, "1d")
                inflow_tx[(entity, day)].append(amount)
                inflow_tx[("all", day)].append(amount)

    for (metric, entity, interval), series in list(pts.items()):
        if metric != "exchange_netflow":
            continue
        running = sum(baselines.values()) if entity == "all" else baselines.get(entity, 0.0)
        reserve = pts[("exchange_reserve", entity, interval)]
        for ts in sorted(series):
            running += series[ts]
            reserve[ts] = running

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
    by_addr: dict[str, list[tuple[str, Enriched]]] = defaultdict(list)
    for e in events:
        by_addr[e.from_address].append(("out", e))
        by_addr[e.to_address].append(("in", e))

    views: dict[str, WalletView] = {}
    for address, legs in by_addr.items():
        label = labels.get(address)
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
