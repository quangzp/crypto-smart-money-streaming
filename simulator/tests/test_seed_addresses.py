"""T1.3 acceptance criteria for config/seed_addresses.yaml."""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

import yaml

SEED_FILE = Path(__file__).resolve().parents[2] / "config" / "seed_addresses.yaml"
ADDRESS_RE = re.compile(r"^0x[0-9a-f]{40}$")
REQUIRED_FIELDS = ("address", "entity_name", "entity_type", "source_label", "source_tag")
ENTITY_TYPES = ("FUND_MM", "CEX", "OTHER")
MAJOR_CEX = ("Binance", "Coinbase", "OKX", "Bybit")


def load_seed() -> dict:
    with SEED_FILE.open(encoding="utf-8") as handle:
        return yaml.safe_load(handle)


def cex_counts(entries: list[dict]) -> Counter:
    counter = Counter()
    for entry in entries:
        if entry["entity_type"] == "CEX":
            name = entry["entity_name"].split(" (")[0]
            counter[name] += 1
    return counter


def test_metadata_is_pinned() -> None:
    doc = load_seed()
    assert doc["version"] == "v1"
    assert doc["chain_id"] == 1
    assert doc["entity_types"] == list(ENTITY_TYPES)
    assert doc["source"]["dataset"] == "dawsbot/eth-labels"
    assert len(doc["source"]["commit"]) == 40


def test_at_least_100_labeled_addresses() -> None:
    entries = load_seed()["addresses"]
    assert len(entries) >= 100
    for entry in entries:
        for field in REQUIRED_FIELDS:
            assert isinstance(entry[field], str) and entry[field], f"empty {field} on {entry}"


def test_addresses_are_unique_and_lowercase() -> None:
    entries = load_seed()["addresses"]
    addresses = [entry["address"] for entry in entries]
    assert all(ADDRESS_RE.match(addr) for addr in addresses)
    assert len(set(addresses)) == len(addresses)


def test_entity_type_mapping() -> None:
    entries = load_seed()["addresses"]
    types = Counter(entry["entity_type"] for entry in entries)
    assert set(types) <= set(ENTITY_TYPES)
    assert types["FUND_MM"] >= 20
    assert types["CEX"] >= 20


def test_each_major_cex_has_at_least_5_wallets() -> None:
    counts = cex_counts(load_seed()["addresses"])
    for cex in MAJOR_CEX:
        assert counts[cex] >= 5, f"{cex} has only {counts[cex]} wallets"


def test_fund_and_cex_entities_are_distinct() -> None:
    entries = load_seed()["addresses"]
    by_type: dict[str, set[str]] = {}
    for entry in entries:
        by_type.setdefault(entry["entity_type"], set()).add(entry["entity_name"])
    assert not by_type["FUND_MM"] & by_type["CEX"]
