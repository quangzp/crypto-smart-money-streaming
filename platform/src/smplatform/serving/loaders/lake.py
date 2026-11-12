from __future__ import annotations

import logging
import os
from collections import defaultdict
from pathlib import Path

from smplatform.core.flows import Points, WalletView
from smplatform.infra.config import load_baselines, load_registry
from smplatform.serving.repositories.memory import MemoryRepository

log = logging.getLogger("lake")
MAX_WALLETS = int(os.environ.get("LAKE_MAX_WALLETS", "20000"))


def _read(root: Path, table: str, addresses: list[str] | None = None):
    from deltalake import DeltaTable

    path = root / table
    if not (path / "_delta_log").exists():
        log.warning("thiếu bảng %s", path)
        return None
    if addresses is None:
        return DeltaTable(str(path)).to_pandas()
    import pyarrow as pa
    import pyarrow.dataset as ds

    dataset = DeltaTable(str(path)).to_pyarrow_dataset()
    return dataset.to_table(filter=ds.field("address").isin(pa.array(addresses))).to_pandas()


def _epoch(series):
    import pandas as pd

    ts = pd.to_datetime(series, utc=True)
    return (ts - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(seconds=1)


def load(lake: str | Path) -> tuple[MemoryRepository, dict]:
    root = Path(lake)
    points: Points = defaultdict(dict)
    stats: dict = {}
    for interval in ("1h", "1d"):
        df = _read(root, f"gold/metrics_{interval}")
        if df is None:
            continue
        df["t"] = _epoch(df["ts"])
        for (metric, entity), g in df.groupby(["metric", "entity"]):
            points[(metric, entity, interval)] = dict(
                zip(g["t"], g["value"].astype(float), strict=True)
            )
        stats[f"points_{interval}"] = len(df)

    market = _read(root, "bronze/market")
    if market is not None:
        market = market[market["symbol"] == "ETHUSDT"]
        market["t"] = _epoch(market["ts"])
        market["t"] = market["t"] - market["t"] % 3600
        for metric, g in market.groupby("metric"):
            points[(metric, "all", "1h")] = dict(
                zip(g["t"], g["value"].astype(float), strict=False)
            )
        stats["market_points"] = len(market)

    alerts = []
    adf = _read(root, "gold/alerts")
    if adf is not None:
        adf["ts"] = _epoch(adf["ts"])
        alerts = adf.drop(columns=["day"]).to_dict("records")

    wallets: dict[str, WalletView] = {}
    prof = _read(root, "gold/wallet_profile")
    if prof is not None:
        stats["wallets_total"] = len(prof)
        registry = set(load_registry().addresses())
        volume = prof["in_usd"].fillna(0) + prof["out_usd"].fillna(0)
        keep = prof.index.isin(volume.nlargest(MAX_WALLETS).index) | prof["address"].isin(registry)
        prof = prof[keep]
        kept = prof["address"].tolist()
        daily = _read(root, "gold/wallet_daily", kept)
        cps = _read(root, "gold/wallet_counterparties", kept)
        recent = _read(root, "gold/wallet_recent", kept)
        by_daily = defaultdict(list)
        if daily is not None:
            daily["ts"] = _epoch(daily["day"])
            for r in daily.drop(columns=["day"]).to_dict("records"):
                by_daily[r.pop("address")].append(r)
        by_cp = defaultdict(list)
        if cps is not None:
            for r in cps.sort_values("rank").to_dict("records"):
                r["address"], addr = r.pop("counterparty"), r["address"]
                by_cp[addr].append(r)
        by_recent = defaultdict(list)
        if recent is not None:
            recent["ts"] = _epoch(recent["ts"])
            for r in recent.sort_values("ts", ascending=False).to_dict("records"):
                r["tx_hash"] = ""
                by_recent[r.pop("address")].append(r)
        prof["first_seen"], prof["last_seen"] = (
            _epoch(prof["first_seen"]),
            _epoch(prof["last_seen"]),
        )
        for p in prof.drop(columns=["updated_at"], errors="ignore").to_dict("records"):
            p["in_amount"] = dict(p.get("in_amount") or {})
            p["out_amount"] = dict(p.get("out_amount") or {})
            p["net_usd"] = (p["in_usd"] or 0) - (p["out_usd"] or 0)
            p.setdefault("source_tag", "")
            a = p["address"]
            wallets[a] = WalletView(
                a, p, sorted(by_daily[a], key=lambda d: d["ts"]), by_cp[a], by_recent[a]
            )
        stats["wallets"] = len(wallets)

    stats["alerts"] = len(alerts)
    repo = MemoryRepository(dict(points), alerts, wallets, reserve_relative=not load_baselines())
    log.info("lake %s: %s", root, stats)
    return repo, stats
