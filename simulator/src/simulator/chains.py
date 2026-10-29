from __future__ import annotations

from dataclasses import dataclass, field
import os
from pathlib import Path
import re
from typing import Any

import yaml


@dataclass(frozen=True)
class NativeTokenConfig:
    symbol: str
    decimals: int = 18


@dataclass(frozen=True)
class TokenConfig:
    contract: str
    decimals: int


@dataclass(frozen=True)
class ChainConfig:
    name: str
    slug: str
    chain_id: int
    native_token: NativeTokenConfig
    tokens: dict[str, TokenConfig] = field(default_factory=dict)
    default_db: str = "simulator.db"
    seed_addresses_path: str = "config/seed_addresses.yaml"
    description: str = ""

    @property
    def token_whitelist(self) -> tuple[str, ...]:
        return (self.native_token.symbol, *tuple(self.tokens.keys()))

    @property
    def token_contracts(self) -> dict[str, str]:
        return {sym: cfg.contract.lower() for sym, cfg in self.tokens.items()}


DEFAULT_CONFIG_PATH = Path("config/chains.yaml")

# Cấu hình dự phòng tĩnh bảo đảm an toàn khi file YAML không có sẵn
BUILTIN_CHAINS: dict[str, ChainConfig] = {
    "ethereum": ChainConfig(
        name="Ethereum Mainnet",
        slug="ethereum",
        chain_id=1,
        native_token=NativeTokenConfig(symbol="ETH", decimals=18),
        tokens={
            "USDT": TokenConfig(
                contract="0xdac17f958d2ee523a2206206994597c13d831ec7", decimals=6
            ),
            "USDC": TokenConfig(
                contract="0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", decimals=6
            ),
            "WBTC": TokenConfig(
                contract="0x2260fac5e5542a773aa44fbcfedf7c193bc2c599", decimals=8
            ),
        },
        default_db="simulator.db",
        seed_addresses_path="config/seed_addresses.yaml",
        description="Ethereum Mainnet hỗ trợ native ETH và các token whitelist USDT/USDC/WBTC.",
    ),
    "base": ChainConfig(
        name="Base",
        slug="base",
        chain_id=8453,
        native_token=NativeTokenConfig(symbol="ETH", decimals=18),
        tokens={},
        default_db="simulator_base.db",
        seed_addresses_path="config/seed_addresses_base.yaml",
        description="Base L2 hỗ trợ native ETH. Chưa cấu hình token ERC-20.",
    ),
    "bsc": ChainConfig(
        name="BNB Smart Chain",
        slug="bsc",
        chain_id=56,
        native_token=NativeTokenConfig(symbol="BNB", decimals=18),
        tokens={},
        default_db="simulator_bsc.db",
        seed_addresses_path="config/seed_addresses_bsc.yaml",
        description="BNB Smart Chain hỗ trợ native BNB. Chưa cấu hình token BEP-20.",
    ),
    "avalanche": ChainConfig(
        name="Avalanche C-Chain",
        slug="avalanche",
        chain_id=43114,
        native_token=NativeTokenConfig(symbol="AVAX", decimals=18),
        tokens={},
        default_db="simulator_avalanche.db",
        seed_addresses_path="config/seed_addresses_avalanche.yaml",
        description="Avalanche C-Chain hỗ trợ native AVAX. Chưa cấu hình token ARC-20.",
    ),
}

SUPPORTED_CHAINS = tuple(BUILTIN_CHAINS.keys())


def _find_config_file(custom_path: str | Path | None = None) -> Path | None:
    if custom_path:
        p = Path(custom_path)
        if p.is_file():
            return p
        return None

    env_path = os.environ.get("CHAINS_CONFIG_PATH")
    if env_path and Path(env_path).is_file():
        return Path(env_path)

    # Thử tìm ở thư mục hiện tại hoặc các cấp cha (để chạy được khi CWD là root hoặc simulator/)
    candidates = [
        DEFAULT_CONFIG_PATH,
        Path("../config/chains.yaml"),
        Path(__file__).resolve().parents[3] / "config" / "chains.yaml",
    ]
    for c in candidates:
        if c.is_file():
            return c
    return None


def load_chains_config(config_path: str | Path | None = None) -> dict[str, ChainConfig]:
    p = _find_config_file(config_path)
    if not p:
        return dict(BUILTIN_CHAINS)

    with open(p, "r", encoding="utf-8") as f:
        doc = yaml.safe_load(f)

    chains_raw = doc.get("chains", {})
    loaded: dict[str, ChainConfig] = {}
    for slug, raw in chains_raw.items():
        native_raw = raw.get("native_token", {})
        native_token = NativeTokenConfig(
            symbol=native_raw.get("symbol", "ETH"),
            decimals=int(native_raw.get("decimals", 18)),
        )

        tokens: dict[str, TokenConfig] = {}
        for sym, tok_raw in (raw.get("tokens") or {}).items():
            tokens[sym] = TokenConfig(
                contract=tok_raw["contract"].lower(),
                decimals=int(tok_raw.get("decimals", 18)),
            )

        loaded[slug.lower()] = ChainConfig(
            name=raw.get("name", slug),
            slug=slug.lower(),
            chain_id=int(raw["chain_id"]),
            native_token=native_token,
            tokens=tokens,
            default_db=raw.get("default_db", f"simulator_{slug.lower()}.db"),
            seed_addresses_path=raw.get("seed_addresses_path", "config/seed_addresses.yaml"),
            description=raw.get("description", ""),
        )
    return loaded


def get_chain_config(
    chain_or_id: str | int, config_path: str | Path | None = None
) -> ChainConfig:
    chains = load_chains_config(config_path)
    # Tìm theo slug string
    if isinstance(chain_or_id, str):
        slug = chain_or_id.lower().strip()
        if slug in chains:
            return chains[slug]
        # Thử parse integer nếu string là số
        if slug.isdigit():
            chain_or_id = int(slug)

    # Tìm theo chain_id integer
    if isinstance(chain_or_id, int):
        for cfg in chains.values():
            if cfg.chain_id == chain_or_id:
                return cfg

    valid_options = ", ".join(chains.keys())
    raise ValueError(
        f"Chain không hợp lệ: '{chain_or_id}'. Các chain được hỗ trợ: {valid_options}"
    )


ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")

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


def classify_entity(label: str, tag: str) -> tuple[str, str]:
    lbl_lower = (label or "").lower()
    tag_lower = (tag or "").lower()

    for kw in CEX_KEYWORDS:
        if kw in lbl_lower or kw in tag_lower:
            entity_name = tag.split(":")[0].strip() if ":" in tag else label.title()
            if not entity_name:
                entity_name = "Exchange"
            return entity_name, "CEX"

    for kw in FUND_KEYWORDS:
        if kw in lbl_lower or kw in tag_lower:
            entity_name = tag.split(":")[0].strip() if ":" in tag else label.title()
            if not entity_name:
                entity_name = "Fund / Market Maker"
            return entity_name, "FUND_MM"

    entity_name = tag.split(":")[0].strip() if ":" in tag else label.title()
    if not entity_name:
        entity_name = "Labeled Entity"
    return entity_name, "OTHER"


def extract_chain_seed_entries(
    csv_file: Any,
    chain_id: int,
    limit: int | None = None,
) -> list[dict[str, str]]:
    import csv
    import io

    if isinstance(csv_file, (str, Path)):
        p = Path(csv_file)
        handle = io.StringIO(p.read_text(encoding="utf-8"))
    elif hasattr(csv_file, "read"):
        handle = csv_file
        if hasattr(handle, "seek"):
            handle.seek(0)
    else:
        raise TypeError(f"csv_file không hợp lệ: {type(csv_file)}")

    reader = csv.DictReader(handle)
    target_cid = str(chain_id)

    valid_entries: list[dict[str, str]] = []
    seen_addresses: set[str] = set()

    for row in reader:
        cid = str(row.get("chainId") or "").strip()
        if cid != target_cid:
            continue

        raw_addr = str(row.get("address") or "").strip()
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

    def sort_key(e: dict[str, str]) -> tuple[int, str, str]:
        return (ENTITY_TYPE_ORDER.get(e["entity_type"], 9), e["entity_name"], e["address"])

    valid_entries.sort(key=sort_key)

    if limit and limit > 0:
        valid_entries = valid_entries[:limit]

    return valid_entries
