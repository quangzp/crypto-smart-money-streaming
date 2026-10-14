"""Census seed wallets: thong ke hoat dong in-window tu simulator.db va chot seed list v2.

T2.1/Risk #2 resolution: seed list giam tu 170 (v1, curate theo RULES) xuong ~50 vi
ACTIVE thuc te, duoc chon bang census tren du lieu transfer da backfill thay vi
curatetruc tiep theo nhan.

Usage:
    python simulator/scripts/census_seed.py \
        [--db simulator.db] [--seed config/seed_addresses.yaml] \
        [--top 50] [--min-fund 10] [--min-cex 15] \
        [--out config/seed_addresses.yaml] [--report census_report.csv]

Modes:
    (default)      bao cao census, khong ghi file
    --out FILE     ghi seed list v2 (top theo volume, dam bao quota FUND_MM/CEX)
    --report FILE  xuat bang census day du ra CSV
"""

from __future__ import annotations

import argparse
import csv
import sqlite3
import sys
import time
from collections import Counter
from pathlib import Path

import yaml

WINDOW_START_BLOCK = 25_706_193  # T2.1: window 9 tuan, start block
MIN_FUND_MM = 10
MIN_CEX = 15
TARGET = 50

# Vi canonical bat buoc giu trong seed list ke ca khi census = 0 (chi tiet o
# khoi docstring): BUSINESS.md dung Binance 14 lam vi du CEX, nhung v1 curate
# theo RULES chi lay cac vi "Binance Dep" + Binance 7 — som Binance 14.
PINNED: list[dict] = [
    {
        "address": "0x28c6c06298d514db089934071355e5743bf21d60",
        "entity_name": "Binance",
        "entity_type": "CEX",
        "source_label": "binance",
        "source_tag": "Binance 14",
    },
]


def load_seed(path: Path) -> tuple[dict, dict[str, dict]]:
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    meta = {e["address"].lower(): e for e in doc["addresses"]}
    return doc, meta


def census(conn: sqlite3.Connection, meta: dict[str, dict]) -> list[dict]:
    rows = conn.execute(
        """
        SELECT addr, COUNT(*) AS n, MIN(bt) AS lo, MAX(bt) AS hi FROM (
            SELECT from_address AS addr, block_time AS bt FROM transfers
            UNION ALL
            SELECT to_address, block_time FROM transfers WHERE to_address IS NOT NULL
        ) GROUP BY addr
        """
    ).fetchall()
    stats = []
    for addr, n, lo, hi in rows:
        if addr not in meta:
            continue
        e = meta[addr]
        stats.append(
            {
                "address": addr,
                "entity_name": e["entity_name"],
                "entity_type": e["entity_type"],
                "source_label": e["source_label"],
                "source_tag": e["source_tag"],
                "in_window_transfers": n,
                "span_days": round((hi - lo) / 86400, 2),
                "first_seen": lo,
                "last_seen": hi,
            }
        )
    stats.sort(key=lambda s: -s["in_window_transfers"])
    return stats


def select(
    stats: list[dict], top: int, min_fund: int, min_cex: int, forced: set[str]
) -> list[dict]:
    """Top theo volume, ep giu cac vi pinned, dam bao quota tung phia."""
    quota = {"FUND_MM": min_fund, "CEX": min_cex}
    picked: list[dict] = [s for s in stats if s["address"] in forced]
    for side, minimum in quota.items():
        side_top = [s for s in stats if s["entity_type"] == side and s["address"] not in forced][
            : max(0, minimum - sum(1 for p in picked if p["entity_type"] == side))
        ]
        picked.extend(side_top)
    seen = {s["address"] for s in picked}
    for s in stats:
        if len(picked) >= top:
            break
        if s["address"] in seen:
            continue
        seen.add(s["address"])
        picked.append(s)
    return picked[:top]


def render_v2(entries: list[dict], stats: list[dict]) -> str:
    def q(t: str) -> str:
        return '"' + t.replace("\\", "\\\\").replace('"', '\\"') + '"'

    total = sum(s["in_window_transfers"] for s in stats)
    pinned_addr = {p["address"] for p in PINNED}
    forced = ", ".join(e["entity_name"] for e in entries if e["address"] in pinned_addr)
    lines = [
        f"# Seed addresses v2 (T2.1/Risk #2 resolution, {time.strftime('%Y-%m-%d')}).",
        "# Chon boi simulator/scripts/census_seed.py tu census transfer in-window",
        f"# (block {WINDOW_START_BLOCK} -> head, du lieu simulator.db backfill + top-up walk):",
        f"# {total} transfers, {len(stats)} vi co data tu v1 (170).",
        f"# Tieu chi: top volume in-window, quota >= {MIN_FUND_MM} FUND_MM / >= {MIN_CEX} CEX",
        f"# + pinned canonical: {forced}.",
        "version: v2",
        "chain_id: 1",
        f"window_start_block: {WINDOW_START_BLOCK}",
        "census:",
        f"  ran_at: {int(time.time())}",
        "  db: simulator.db (T2.1 backfill + walk_window top-up)",
        "  source_list: v1 (dawsbot/eth-labels, curate RULES)",
        "entity_types:",
        "  - FUND_MM",
        "  - CEX",
        "  - OTHER",
        f"addresses:  # {len(entries)} entries",
    ]
    for e in entries:
        lines += [
            f"  - address: {q(e['address'])}",
            f"    entity_name: {q(e['entity_name'])}",
            f"    entity_type: {e['entity_type']}",
            f"    source_label: {q(e['source_label'])}",
            f"    source_tag: {q(e['source_tag'])}",
            f"    census_transfers: {e['in_window_transfers']}",
            f"    census_span_days: {e['span_days']}",
        ]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", default="simulator.db")
    p.add_argument("--seed", type=Path, default=Path("config/seed_addresses.yaml"))
    p.add_argument("--top", type=int, default=TARGET)
    p.add_argument("--min-fund", type=int, default=MIN_FUND_MM)
    p.add_argument("--min-cex", type=int, default=MIN_CEX)
    p.add_argument("--out", type=Path)
    p.add_argument("--report", type=Path)
    p.add_argument(
        "--apply-db",
        action="store_true",
        help="dong bo bang seed_addresses (whitelist Data API) = selection",
    )
    args = p.parse_args(argv)

    _, meta = load_seed(args.seed)
    conn = sqlite3.connect(f"file:{args.db}?mode=ro", uri=True)
    stats = census(conn, meta)
    conn.close()

    by_addr = {s["address"]: s for s in stats}
    for pin in PINNED:
        if pin["address"] in by_addr:
            continue
        entry = {**pin, "in_window_transfers": 0, "span_days": 0.0, "first_seen": 0, "last_seen": 0}
        stats.insert(0, entry)
        by_addr[entry["address"]] = entry

    active = [s for s in stats if s["in_window_transfers"] > 0]
    by_type = Counter(s["entity_type"] for s in active)
    print(f"seed wallets with data: {len(active)}/{len(meta)}")
    print(f"by type: {dict(by_type)}")
    print(f"span >= 56d: {sum(1 for s in active if s['span_days'] >= 56)}")
    for s in active[:60]:
        print(
            f"  {s['in_window_transfers']:>7,} {s['span_days']:>5.1f}d "
            f"{s['entity_type']:<8} {s['entity_name']:<24} {s['address'][:16]}..."
        )

    if args.report:
        with args.report.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(stats[0].keys()))
            w.writeheader()
            w.writerows(stats)
        print(f"report -> {args.report}")

    if args.out:
        forced = {p["address"] for p in PINNED}
        picked = select(stats, args.top, args.min_fund, args.min_cex, forced)
        types = Counter(e["entity_type"] for e in picked)
        args.out.write_text(render_v2(picked, stats), encoding="utf-8")
        print(f"selected {len(picked)} ({dict(types)}) -> {args.out}")

    if args.apply_db:
        forced = {p["address"] for p in PINNED}
        picked = select(stats, args.top, args.min_fund, args.min_cex, forced)
        w = sqlite3.connect(args.db)
        with w:
            w.execute("DELETE FROM seed_addresses")
            w.executemany(
                "INSERT INTO seed_addresses (address, source_label, added_at) VALUES (?, ?, ?)",
                [(e["address"], e["source_label"], int(time.time())) for e in picked],
            )
        w.close()
        print(f"seed_addresses table -> {len(picked)} vi (whitelist Data API)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
