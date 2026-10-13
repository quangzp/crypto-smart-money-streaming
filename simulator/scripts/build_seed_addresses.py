"""Build config/seed_addresses.yaml from the dawsbot/eth-labels dataset.

T1.3 (Owner A): curate >=100 labeled seed addresses (funds/MM + CEX hot/deposit)
mapped to FUND_MM | CEX | OTHER, deterministic output.

Usage:
    python simulator/scripts/build_seed_addresses.py --csv <path to accounts.csv>
        [--out config/seed_addresses.yaml]  (default: <repo root>/config/seed_addresses.yaml)

Dataset: https://github.com/dawsbot/eth-labels (branch v1), file data/csv/accounts.csv,
filtered to chainId=1. The CSV is not committed (12 MB); re-run this script to regenerate.
"""

from __future__ import annotations

import argparse
import csv
import re
import sys
import textwrap
from collections import Counter
from pathlib import Path

SOURCE_DATASET = "dawsbot/eth-labels"
SOURCE_REF = "v1"
SOURCE_COMMIT = "d9b21aefeded56f7fce7208d6fa173d128526c1b"
SOURCE_BLOB_SHA = "a792297da2fcfb70478e286f3f75150185f9a24c"
SOURCE_URL = "https://raw.githubusercontent.com/dawsbot/eth-labels/v1/data/csv/accounts.csv"
SOURCE_NOTES = (
    "Wallets labeled by Etherscan via dawsbot/eth-labels, chainId=1. "
    "Quirks kept faithful in source_label/source_tag: (1) Etherscan tags Binance "
    "deposit addresses with label 'bilaxy' and nameTag 'Binance Dep: <user addr>'; "
    "(2) eth-labels v1 has no Bybit hot/deposit wallets, only BitDAO custody wallets "
    "controlled by Bybit ('BitDAO: Bybit Locked/Flexible') and hack-related "
    "'bybit-exploit' addresses kept here as OTHER."
)

ADDRESS_RE = re.compile(r"^0x[0-9a-f]{40}$")

# Nguồn bổ sung: ví NÓNG của sàn (eth-labels v1 không có Binance 14/15/16…, Bybit) — Dune Spellbook,
# chọn ví đang hoạt động bằng simulator/scripts/scan_cex_activity.py → config/cex_hot_wallets.txt
SPELLBOOK_DATASET = "duneanalytics/spellbook"
SPELLBOOK_COMMIT = "e98fc1f2aa08bb84bb87768e6e12fc5c183d28a4"
SPELLBOOK_URL = (
    "https://raw.githubusercontent.com/duneanalytics/spellbook/"
    f"{SPELLBOOK_COMMIT}/dbt_subprojects/hourly_spellbook/models/_sector/cex/addresses/chains/"
    "cex_evms_addresses.sql"
)
DEFAULT_HOT_WALLETS = Path(__file__).resolve().parents[2] / "config" / "cex_hot_wallets.txt"

Rule = tuple[str, str, "re.Pattern[str]", int]

# (entity_name, entity_type, nameTag regex on rows already filtered by label, cap)
RULES: list[tuple[str, str, str, str, int]] = [
    # --- CEX: hot / deposit / cold wallets ---
    ("Binance", "CEX", "bilaxy", r"^Binance Dep:", 12),
    ("Binance", "CEX", "cold-wallet", r"^Binance 7$", 1),
    (
        "Coinbase",
        "CEX",
        "coinbase",
        r"^Coinbase( \d+)?$|^Coinbase( Cold \d+|: Deposit Funder \d+|: LINK Hot \d+"
        r"| Prime \d+|: Commerce Fee \d+| Fees|: ERC20 Distributor)$",
        18,
    ),
    ("OKX", "CEX", "okx", r"^OKX( \d+)?$|^OKX: Deposit Funder \d+$", 10),
    ("Bybit", "CEX", "bitdao", r"^BitDAO: By[Bb]it (Locked \d+|Flexible|Contribution)$", 8),
    ("Kraken", "CEX", "kraken", r"^Kraken( \d+)?$|^Kraken: (Hot Wallet \d+|Cold Wallet)$", 6),
    ("Bitfinex", "CEX", "bitfinex", r"^Bitfinex( \d+)?$", 6),
    ("Gemini", "CEX", "gemini", r"^Gemini( \d+)?$|^Gemini: Cold Wallet$", 6),
    ("KuCoin", "CEX", "kucoin", r"^KuCoin( \d+)?$|^KuCoin: Deposit Funder( \d+)?$", 6),
    ("Bithumb", "CEX", "bithumb", r"^Bithumb( \d+)?$|^Bithumb: Deposit Funder( \d+)?$", 5),
    ("Upbit", "CEX", "upbit", r"^Upbit( \d+)?$|^Upbit: Cold Wallet$", 5),
    ("Bitget", "CEX", "bitget", r"^Bitget(?! Dep)( \d+)?$", 5),
    # --- Funds / market makers ---
    ("Alameda Research", "FUND_MM", "alameda-research", r"^Alameda Research", 28),
    ("Alameda Research", "FUND_MM", "fund", r"^Alameda Research", 28),
    ("Wintermute", "FUND_MM", "wintermute", r"^Wintermute", 8),
    ("Galaxy Digital", "FUND_MM", "galaxy-digital", r"^Galaxy Digital", 10),
    ("Jump Trading", "FUND_MM", "fund", r"^Jump Trading", 3),
    ("Three Arrows Capital", "FUND_MM", "fund", r"^Three Arrows Capital", 3),
    ("Amber Group", "FUND_MM", "fund", r"^Amber Group", 2),
    ("Cumberland", "FUND_MM", "fund", r"^Cumberland", 2),
    ("DWF Labs", "FUND_MM", "fund", r"^DWF ?Labs", 3),
    ("FalconX", "FUND_MM", "fund", r"^FalconX", 1),
    ("a16z", "FUND_MM", "fund", r"^a16z$", 1),
    ("GSR", "FUND_MM", "fund", r"^GSR", 1),
    ("Auros Global", "FUND_MM", "fund", r"^Auros Global$", 1),
    ("Framework Ventures", "FUND_MM", "fund", r"^Framework Ventures", 1),
    ("ParaFi Capital", "FUND_MM", "fund", r"^ParaFi Capital", 2),
    ("Maven 11", "FUND_MM", "fund", r"^Maven 11", 2),
    ("Nascent", "FUND_MM", "fund", r"^Nascent", 2),
    ("Matrixport", "FUND_MM", "fund", r"^Matrixport", 1),
    ("HashKey", "FUND_MM", "fund", r"^HashKey", 1),
    ("Spartan Group", "FUND_MM", "fund", r"^Spartan Group$", 1),
    ("DeFiance Capital", "FUND_MM", "fund", r"^[Dd]e[Ff]iance Capital", 3),
    ("Arca", "FUND_MM", "fund", r"^Arca", 1),
    ("Fasanara Capital", "FUND_MM", "fund", r"^Fasanara Capital", 1),
    ("Infinity Ventures Crypto", "FUND_MM", "fund", r"^Infinity Ventures Crypto$", 1),
    ("Taureon Capital", "FUND_MM", "fund", r"^Taureon Capital$", 1),
    # --- OTHER: labeled but neither fund/MM nor CEX wallet ---
    ("Bybit Exploiter", "OTHER", "bybit-exploit", r"^[Bb]y[Bb]it Exploiter", 4),
]

ENTITY_TYPE_ORDER = {"FUND_MM": 0, "CEX": 1, "OTHER": 2}


def load_rows(csv_path: Path) -> list[dict[str, str]]:
    rows = []
    with csv_path.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            if row["chainId"] == "1" and ADDRESS_RE.match(row["address"]):
                rows.append(row)
    return rows


def curate(rows: list[dict[str, str]]) -> list[dict[str, str]]:
    by_label: dict[str, list[dict[str, str]]] = {}
    for row in rows:
        by_label.setdefault(row["label"], []).append(row)

    selected: list[dict[str, str]] = []
    seen: set[str] = set()
    for entity_name, entity_type, label, tag_pattern, cap in RULES:
        tag_re = re.compile(tag_pattern)
        candidates = [
            row
            for row in by_label.get(label, [])
            if row["address"] not in seen and tag_re.match(row["nameTag"].strip())
        ]
        candidates.sort(key=lambda row: (row["address"], row["nameTag"]))
        picked = 0
        for row in candidates:
            if picked >= cap:
                break
            if row["address"] in seen:
                continue
            seen.add(row["address"])
            picked += 1
            selected.append(
                {
                    "address": row["address"],
                    "entity_name": entity_name,
                    "entity_type": entity_type,
                    "source_label": row["label"],
                    "source_tag": row["nameTag"].strip(),
                }
            )

    def sort_key(entry: dict[str, str]) -> tuple[int, str, str]:
        return (ENTITY_TYPE_ORDER[entry["entity_type"]], entry["entity_name"], entry["address"])

    selected.sort(key=sort_key)
    return selected


def load_hot_wallets(path: Path) -> list[dict[str, str]]:
    """Allowlist ví nóng (address, sàn, tên Spellbook) — chọn theo mức hoạt động, commit git."""
    if not path.exists():
        return []
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip() or line.startswith("#"):
            continue
        address, cex, name = line.split("\t")[:3]
        out.append(
            {
                "address": address.strip().lower(),
                "entity_name": cex.strip(),
                "entity_type": "CEX",
                "source_label": "dune-spellbook",
                "source_tag": name.strip(),
            }
        )
    return out


def merge(entries: list[dict[str, str]], extra: list[dict[str, str]]) -> list[dict[str, str]]:
    seen = {entry["address"] for entry in entries}
    merged = entries + [e for e in extra if e["address"] not in seen]
    merged.sort(key=lambda e: (ENTITY_TYPE_ORDER[e["entity_type"]], e["entity_name"], e["address"]))
    return merged


def validate(entries: list[dict[str, str]]) -> None:
    errors: list[str] = []
    if len(entries) < 100:
        errors.append(f"need >=100 addresses, got {len(entries)}")
    addresses = [entry["address"] for entry in entries]
    dupes = [addr for addr, count in Counter(addresses).items() if count > 1]
    if dupes:
        errors.append(f"duplicate addresses: {dupes[:5]}")
    for entry in entries:
        if not ADDRESS_RE.match(entry["address"]):
            errors.append(f"bad address format: {entry['address']}")
        if entry["entity_type"] not in ENTITY_TYPE_ORDER:
            errors.append(f"bad entity_type: {entry['entity_type']}")
        if not entry["entity_name"] or not entry["source_label"] or not entry["source_tag"]:
            errors.append(f"missing label fields on {entry['address']}")
    counts = Counter(entry["entity_name"] for entry in entries if entry["entity_type"] == "CEX")
    for cex in ("Binance", "Coinbase", "OKX", "Bybit"):
        n = sum(
            count for name, count in counts.items() if name == cex or name.startswith(cex + " (")
        )
        if n < 5:
            errors.append(f"CEX {cex} has only {n} wallets (<5)")
    if errors:
        raise SystemExit("validation failed:\n  - " + "\n  - ".join(errors))


def render(entries: list[dict[str, str]]) -> str:
    def q(text: str) -> str:
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'

    lines = [
        "# Seed addresses for smart-money monitoring (T1.3, owner A).",
        "# Curated from dawsbot/eth-labels via simulator/scripts/build_seed_addresses.py.",
        "# Do not edit by hand: regenerate with simulator/scripts/build_seed_addresses.py.",
        "# entity_type mapping: FUND_MM = funds/market makers,",
        "#                       CEX = exchange hot/deposit/cold, OTHER = labeled misc.",
        "version: v1",
        "chain_id: 1",
        "source:",
        f"  dataset: {SOURCE_DATASET}",
        f"  ref: {SOURCE_REF}",
        f"  commit: {SOURCE_COMMIT}",
        f"  file_blob_sha: {SOURCE_BLOB_SHA}",
        f"  url: {SOURCE_URL}",
        "  notes: >-",
    ]
    lines += ["    " + line for line in textwrap.wrap(SOURCE_NOTES, width=92)]
    if any(entry["source_label"] == "dune-spellbook" for entry in entries):
        lines += [
            "extra_sources:",
            f"  - dataset: {SPELLBOOK_DATASET}",
            f"    commit: {SPELLBOOK_COMMIT}",
            f"    url: {SPELLBOOK_URL}",
            "    selection: config/cex_hot_wallets.txt (simulator/scripts/scan_cex_activity.py)",
        ]
    lines += [
        "entity_types:",
        "  - FUND_MM",
        "  - CEX",
        "  - OTHER",
        f"addresses:  # {len(entries)} entries",
    ]
    for entry in entries:
        lines += [
            f"  - address: {q(entry['address'])}",
            f"    entity_name: {q(entry['entity_name'])}",
            f"    entity_type: {entry['entity_type']}",
            f"    source_label: {q(entry['source_label'])}",
            f"    source_tag: {q(entry['source_tag'])}",
        ]
    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, required=True, help="path to eth-labels accounts.csv")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "config" / "seed_addresses.yaml",
    )
    parser.add_argument(
        "--hot-wallets", type=Path, default=DEFAULT_HOT_WALLETS, help="allowlist ví nóng sàn"
    )
    args = parser.parse_args()

    entries = merge(curate(load_rows(args.csv)), load_hot_wallets(args.hot_wallets))
    validate(entries)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(render(entries), encoding="utf-8")

    by_type = Counter(entry["entity_type"] for entry in entries)
    by_entity = Counter(entry["entity_name"] for entry in entries)
    print(f"wrote {args.out} ({len(entries)} addresses: {dict(by_type)})")
    for name, count in sorted(by_entity.items()):
        print(f"  {count:3d}  {name}")


if __name__ == "__main__":
    sys.exit(main())
