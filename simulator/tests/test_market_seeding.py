from pathlib import Path

import yaml

from simulator.seeding.market import generate

ENTRIES = yaml.safe_load(
    (Path(__file__).resolve().parents[2] / "config" / "seed_addresses.yaml").read_text(
        encoding="utf-8"
    )
)["addresses"]
SEED_ADDRS = {e["address"] for e in ENTRIES}
END = 1_791_820_800


def test_deterministic_and_unique_keys():
    a = generate(ENTRIES, days=3, seed=7, end_time=END)
    b = generate(ENTRIES, days=3, seed=7, end_time=END)
    assert a == b
    keys = {(r["tx_hash"], r["log_index"]) for r in a}
    assert len(keys) == len(a)
    assert generate(ENTRIES, days=3, seed=8, end_time=END) != a


def test_rows_follow_data_api_contract():
    rows = generate(ENTRIES, days=2, seed=1, end_time=END)
    assert rows == sorted(rows, key=lambda r: (r["block_number"], r["log_index"], r["tx_hash"]))
    for r in rows:
        assert r["from_address"] in SEED_ADDRS or r["to_address"] in SEED_ADDRS  # Data API trả được
        assert int(r["amount_raw"]) > 0 and r["to_address"] is not None
        assert (r["token_address"] is None) == (r["token_symbol"] == "ETH")
        assert END - 2 * 86400 <= r["block_time"] < END
