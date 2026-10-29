from __future__ import annotations

import argparse
import csv
import io
import os
import re
import sys
import textwrap
from collections import Counter
from pathlib import Path
from typing import Any

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

import httpx
import yaml

SOURCE_DATASET = "dawsbot/eth-labels"
SOURCE_REF = "v1"
SOURCE_COMMIT = "d9b21aefeded56f7fce7208d6fa173d128526c1b"
SOURCE_BLOB_SHA = "a792297da2fcfb70478e286f3f75150185f9a24c"
SOURCE_URL = "https://raw.githubusercontent.com/dawsbot/eth-labels/v1/data/csv/accounts.csv"
SOURCE_NOTES = (
    "Wallets labeled by Etherscan via dawsbot/eth-labels. Quirks kept faithful "
    "in source_label/source_tag: (1) Etherscan tags Binance deposit addresses with "
    "label 'bilaxy' and nameTag 'Binance Dep: <user addr>'; (2) eth-labels v1 has "
    "no Bybit hot/deposit wallets, only BitDAO custody wallets controlled by Bybit "
    "('BitDAO: Bybit Locked/Flexible') and hack-related 'bybit-exploit' addresses."
)

ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")

SPELLBOOK_DATASET = "duneanalytics/spellbook"
SPELLBOOK_COMMIT = "e98fc1f2aa08bb84bb87768e6e12fc5c183d28a4"
SPELLBOOK_URL = (
    "https://raw.githubusercontent.com/duneanalytics/spellbook/"
    f"{SPELLBOOK_COMMIT}/dbt_subprojects/hourly_spellbook/models/_sector/cex/addresses/chains/"
    "cex_evms_addresses.sql"
)
DEFAULT_HOT_WALLETS = Path(__file__).resolve().parents[2] / "config" / "cex_hot_wallets.txt"

CHAIN_METADATA: dict[str, dict[str, Any]] = {
    "ethereum": {
        "chain_id": 1,
        "name": "Ethereum Mainnet",
        "default_out": "config/seed_addresses.yaml",
    },
    "base": {
        "chain_id": 8453,
        "name": "Base",
        "default_out": "config/seed_addresses_base.yaml",
    },
    "bsc": {
        "chain_id": 56,
        "name": "BNB Smart Chain",
        "default_out": "config/seed_addresses_bsc.yaml",
    },
    "avalanche": {
        "chain_id": 43114,
        "name": "Avalanche C-Chain",
        "default_out": "config/seed_addresses_avalanche.yaml",
    },
}

CHAIN_ID_TO_SLUG = {meta["chain_id"]: slug for slug, meta in CHAIN_METADATA.items()}

# Từ khóa phân loại CEX
CEX_KEYWORDS = (
    "exchange",
    "coinbase",
    "binance",
    "okx",
    "bybit",
    "kraken",
    "bitfinex",
    "kucoin",
    "gate",
    "bitget",
    "bithumb",
    "upbit",
    "phemex",
    "hot-wallet",
    "deposit",
    "cex",
    "huobi",
    "htx",
    "crypto.com",
    "gemini",
)

# Từ khóa phân loại FUND_MM
FUND_KEYWORDS = (
    "fund",
    "alameda",
    "wintermute",
    "jump",
    "trading",
    "galaxy",
    "amber",
    "cumberland",
    "dwf",
    "a16z",
    "gsr",
    "parafi",
    "maven",
    "nascent",
    "matrixport",
    "hashkey",
    "spartan",
    "defiance",
    "capital",
    "ventures",
    "market maker",
    "arca",
    "fasanara",
    "taureon",
)

ENTITY_TYPE_ORDER = {"FUND_MM": 0, "CEX": 1, "OTHER": 2}


def fetch_csv_content(csv_path_or_url: str | Path | None = None) -> io.StringIO:
    if csv_path_or_url:
        p = Path(csv_path_or_url)
        if p.is_file():
            return io.StringIO(p.read_text(encoding="utf-8"))
        if str(csv_path_or_url).startswith("http://") or str(csv_path_or_url).startswith("https://"):
            response = httpx.get(str(csv_path_or_url), timeout=60.0)
            response.raise_for_status()
            return io.StringIO(response.text)

    # Thử tìm file accounts.csv ở local cache
    candidates = [
        Path("accounts.csv"),
        Path("config/accounts.csv"),
        Path(__file__).resolve().parents[2] / "config" / "accounts.csv",
    ]
    for c in candidates:
        if c.is_file():
            return io.StringIO(c.read_text(encoding="utf-8"))

    # Tải trực tiếp từ URL chính thức của eth-labels
    print(f"Đang tải dữ liệu nhãn từ {SOURCE_URL}...")
    response = httpx.get(SOURCE_URL, timeout=90.0)
    response.raise_for_status()
    return io.StringIO(response.text)


def classify_entity(label: str, tag: str) -> tuple[str, str]:
    lbl_lower = (label or "").lower()
    tag_lower = (tag or "").lower()

    # Nhận diện CEX
    for kw in CEX_KEYWORDS:
        if kw in lbl_lower or kw in tag_lower:
            entity_name = tag.split(":")[0].strip() if ":" in tag else label.title()
            if not entity_name:
                entity_name = "Exchange"
            return entity_name, "CEX"

    # Nhận diện FUND_MM
    for kw in FUND_KEYWORDS:
        if kw in lbl_lower or kw in tag_lower:
            entity_name = tag.split(":")[0].strip() if ":" in tag else label.title()
            if not entity_name:
                entity_name = "Fund / Market Maker"
            return entity_name, "FUND_MM"

    # Các loại khác (Bridges, Validators, Protocols)
    entity_name = tag.split(":")[0].strip() if ":" in tag else label.title()
    if not entity_name:
        entity_name = "Labeled Entity"
    return entity_name, "OTHER"


def extract_chain_seed_entries(
    csv_file: io.StringIO | Path | str,
    chain_id: int,
    limit: int | None = None,
) -> list[dict[str, str]]:
    if isinstance(csv_file, (str, Path)):
        handle = fetch_csv_content(csv_file)
    else:
        handle = csv_file
        handle.seek(0)

    reader = csv.DictReader(handle)
    target_cid = str(chain_id)

    valid_entries: list[dict[str, str]] = []
    seen_addresses: set[str] = set()

    for row in reader:
        cid = str(row.get("chainId") or "").strip()
        if cid != target_cid:
            continue

        raw_addr = str(row.get("address") or "").strip()
        # Kiểm tra định dạng địa chỉ EVM hợp lệ và loại bỏ các địa chỉ truncated có '...'
        if not ADDRESS_RE.match(raw_addr):
            continue

        addr = raw_addr.lower()
        if addr in seen_addresses:
            continue
        seen_addresses.add(addr)

        label = str(row.get("label") or "").strip()
        tag = str(row.get("nameTag") or "").strip()
        entity_name, entity_type = classify_entity(label, tag)

        valid_entries.append(
            {
                "address": addr,
                "entity_name": entity_name,
                "entity_type": entity_type,
                "source_label": label or "eth-labels",
                "source_tag": tag or label,
            }
        )

    # Sắp xếp ưu tiên: FUND_MM -> CEX -> OTHER, sau đó theo entity_name và address
    def sort_key(e: dict[str, str]) -> tuple[int, str, str]:
        return (ENTITY_TYPE_ORDER.get(e["entity_type"], 9), e["entity_name"], e["address"])

    valid_entries.sort(key=sort_key)

    if limit and limit > 0:
        valid_entries = valid_entries[:limit]

    return valid_entries


def render_seed_yaml(entries: list[dict[str, str]], chain_id: int, chain_slug: str) -> str:
    def q(text: str) -> str:
        return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'

    chain_name = CHAIN_METADATA.get(chain_slug, {}).get("name", chain_slug.title())
    lines = [
        f"# Seed addresses for smart-money monitoring — {chain_name} (chain_id: {chain_id}).",
        f"# Curated from {SOURCE_DATASET} via simulator/scripts/build_seed_addresses.py.",
        "# Do not edit by hand: regenerate with simulator/scripts/build_seed_addresses.py.",
        "# entity_type mapping: FUND_MM = funds/market makers,",
        "#                       CEX = exchange hot/deposit/cold, OTHER = labeled misc.",
        "version: v1",
        f"chain_id: {chain_id}",
        f"chain_slug: {chain_slug}",
        "source:",
        f"  dataset: {SOURCE_DATASET}",
        f"  ref: {SOURCE_REF}",
        f"  commit: {SOURCE_COMMIT}",
        f"  file_blob_sha: {SOURCE_BLOB_SHA}",
        f"  url: {SOURCE_URL}",
        "  notes: >-",
    ]
    lines += ["    " + line for line in textwrap.wrap(SOURCE_NOTES, width=92)]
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build curated seed addresses for multi-chain")
    parser.add_argument(
        "--chain",
        choices=["ethereum", "base", "bsc", "avalanche"],
        default="ethereum",
        help="chọn blockchain để xuất danh sách ví (mặc định: ethereum)",
    )
    parser.add_argument("--chain-id", type=int, default=None, help="Chain ID nếu muốn chỉ định trực tiếp")
    parser.add_argument("--csv", type=Path, default=None, help="đường dẫn file accounts.csv (nếu không có sẽ tự tải)")
    parser.add_argument("--out", "--output", dest="out", type=Path, default=None, help="file đầu ra (mặc định theo chain trong config/)")
    parser.add_argument("--limit", type=int, default=None, help="giới hạn số lượng ví xuất ra (để tạo bộ mẫu nhỏ)")
    args = parser.parse_args(argv)
    if args.limit is not None and args.limit <= 0:
        parser.error("--limit phải > 0.")

    chain_slug = args.chain.lower()
    meta = CHAIN_METADATA.get(chain_slug)
    chain_id = args.chain_id or (meta["chain_id"] if meta else 1)
    if chain_id != meta["chain_id"]:
        parser.error("--chain-id không khớp --chain; hãy chọn đúng slug blockchain.")

    out_path = args.out
    if out_path is None:
        rel_path = meta["default_out"] if meta else f"config/seed_addresses_{chain_slug}.yaml"
        out_path = Path(__file__).resolve().parents[2] / rel_path

    csv_content = fetch_csv_content(args.csv)
    entries = extract_chain_seed_entries(csv_content, chain_id=chain_id, limit=args.limit)

    if not entries:
        print(f"CẢNH BÁO: Không tìm thấy ví hợp lệ nào cho {chain_slug} (chain_id={chain_id}).", file=sys.stderr)
        return 1

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(render_seed_yaml(entries, chain_id, chain_slug), encoding="utf-8")

    by_type = Counter(e["entity_type"] for e in entries)
    print(f"Đã xuất {out_path} ({len(entries)} ví: {dict(by_type)}) cho chain {chain_slug} (id={chain_id})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
