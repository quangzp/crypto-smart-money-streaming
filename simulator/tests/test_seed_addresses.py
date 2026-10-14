"""Seed list v2 acceptance criteria (T2.1/Risk #2 resolution).

AC moi (thay cho T1.3 ">=100 vi curate" va T2.1 ">=90% cua 170 co >=8 tuan"):
">=50 vi co du lieu transfer trong window (block 25,706,193 -> head)", du chot
boi simulator/scripts/census_seed.py tren census transfer that cua simulator.db.
Thanh phan dam bao ca 2 phia cua rule alert: FUND_MM (nguon dump) + CEX (dich) + >=1
OTHER cho synthetic pick_roles.
"""

from __future__ import annotations

import re
from collections import Counter
from pathlib import Path

import yaml

SEED_FILE = Path(__file__).resolve().parents[2] / "config" / "seed_addresses.yaml"
ADDRESS_RE = re.compile(r"^0x[0-9a-f]{40}$")
REQUIRED_FIELDS = (
    "address",
    "entity_name",
    "entity_type",
    "source_label",
    "source_tag",
    "census_transfers",
    "census_span_days",
)
ENTITY_TYPES = ("FUND_MM", "CEX", "OTHER")
WINDOW_START_BLOCK = 25_706_193
MIN_WALLETS = 50
PINNED = {"0x28c6c06298d514db089934071355e5743bf21d60"}  # Binance 14 (vi du CEX cua BUSINESS.md)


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
    assert doc["version"] == "v2"
    assert doc["chain_id"] == 1
    assert doc["entity_types"] == list(ENTITY_TYPES)
    assert doc["window_start_block"] == WINDOW_START_BLOCK
    assert isinstance(doc["census"]["ran_at"], int)


def test_at_least_50_addresses_with_census_data() -> None:
    entries = load_seed()["addresses"]
    assert len(entries) >= MIN_WALLETS
    for entry in entries:
        for field in REQUIRED_FIELDS:
            assert entry.get(field) is not None, f"missing {field} on {entry['address']}"
        assert isinstance(entry["census_transfers"], int)
        assert entry["census_transfers"] >= 0
        assert isinstance(entry["census_span_days"], (int, float))


def test_addresses_are_unique_and_lowercase() -> None:
    entries = load_seed()["addresses"]
    addresses = [entry["address"] for entry in entries]
    assert all(ADDRESS_RE.match(addr) for addr in addresses)
    assert len(set(addresses)) == len(addresses)


def test_entity_type_mapping() -> None:
    entries = load_seed()["addresses"]
    types = Counter(entry["entity_type"] for entry in entries)
    assert set(types) <= set(ENTITY_TYPES)
    assert types["FUND_MM"] >= 15
    assert types["CEX"] >= 15
    assert types["OTHER"] >= 1


def test_pinned_canonical_wallets_present() -> None:
    addresses = {entry["address"] for entry in load_seed()["addresses"]}
    assert addresses >= PINNED


def test_fund_and_cex_entities_are_distinct() -> None:
    entries = load_seed()["addresses"]
    by_type: dict[str, set[str]] = {}
    for entry in entries:
        by_type.setdefault(entry["entity_type"], set()).add(entry["entity_name"])
    assert not by_type["FUND_MM"] & by_type["CEX"]
