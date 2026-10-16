"""Bộ luật chất lượng dùng chung (``rules/quality.py``) trên bản ghi gốc Data API v3.

Golden fixtures ``fixtures/transfer_raw`` (chuyển từ ``transfer_v1``): bản hợp lệ ra đúng dòng
silver (Transfer v1 + giá), bản hỏng vào quarantine với đúng lý do. Giá khớp ``PriceTable`` cũ.
"""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from smplatform.ingest.prices import PriceTable
from smplatform.rules.quality import PRICES_SCHEMA, SILVER_SCHEMA, classify, parse_raw

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_raw"

INVALID_REASONS = {
    "bad_amount_raw.json": "bad_amount_raw",
    "bad_decimals.json": "bad_decimals",
    "bad_token_symbol.json": "unknown_token_symbol",
    "erc20_missing_token_address.json": "token_address_mismatch",
    "eth_with_token_address.json": "token_address_mismatch",
    "missing_block_time.json": "missing_required_field",
    "not_json.json": "invalid_json_or_schema",
    "null_from_address.json": "missing_required_field",
    "unknown_field.json": "unexpected_field",
    "uppercase_tx_hash.json": "bad_tx_hash",
    "zero_amount.json": "amount_must_be_positive",
}
ETH_PRICE = {"2024-09-25": 2600.0, "2024-09-26": 2650.0}  # ngày của các fixture


def _prices(spark, rows=None):
    rows = rows or [("ETH", d, p) for d, p in ETH_PRICE.items()] + [
        ("WBTC", d, 64_000.0) for d in ETH_PRICE
    ]
    return spark.createDataFrame(rows, PRICES_SCHEMA)


def _payloads(spark, payloads: list[str]):
    return parse_raw(spark.createDataFrame([(p,) for p in payloads], "payload string"))


def test_every_invalid_fixture_is_quarantined_with_its_reason(spark) -> None:
    names = sorted(INVALID_REASONS)
    payloads = [(FIXTURES / "invalid" / n).read_text(encoding="utf-8") for n in names]
    silver, quarantine = classify(_payloads(spark, payloads), _prices(spark))
    assert silver.count() == 0
    by_payload = {r["payload"]: r["reason"] for r in quarantine.collect()}
    assert len(by_payload) == len(names)
    for name, payload in zip(names, payloads, strict=True):
        assert by_payload[payload] == INVALID_REASONS[name], name


def test_valid_fixtures_become_silver_rows_with_exact_amount_and_price(spark) -> None:
    files = sorted((FIXTURES / "valid").glob("*.json"))
    raws = [json.loads(f.read_text(encoding="utf-8")) for f in files]
    payloads = [f.read_text(encoding="utf-8") for f in files]
    silver, quarantine = classify(_payloads(spark, payloads), _prices(spark))
    assert quarantine.count() == 0
    rows = {r["dedup_key"]: r.asDict() for r in silver.collect()}
    assert len(rows) == len(raws)
    table = PriceTable({"ETH": ETH_PRICE, "WBTC": dict.fromkeys(ETH_PRICE, 64_000.0)})
    for raw in raws:
        row = rows[f"{raw['tx_hash']}:{raw['log_index']}"]
        amount = Decimal(raw["amount_raw"]).scaleb(-raw["decimals"])
        assert row["amount"] == amount
        assert row["price_usd"] == table.price(raw["token_symbol"], raw["block_time"])
        assert row["value_usd"] == float(amount) * row["price_usd"], "giống hệt quality gate cũ"
        assert (row["schema_version"], row["source"]) == ("v1", "rpc")
        assert row["to_address"] == raw["to_address"]
    assert [f.name for f in silver.schema.fields] == [f.name for f in SILVER_SCHEMA.fields]


def test_price_fallbacks_match_old_price_table(spark) -> None:
    """Ngoài bảng giá: stablecoin 1.0; ETH sau ngày cuối = giá cuối, trước ngày đầu = giá đầu."""
    base = json.loads((FIXTURES / "valid" / "eth_native_transfer.json").read_text(encoding="utf-8"))
    usdc = json.loads((FIXTURES / "valid" / "usdt_cex_dump.json").read_text(encoding="utf-8"))
    later, earlier = 1_800_000_000, 1_600_000_000
    cases = [
        {**base, "tx_hash": "0x" + "1" * 64, "block_time": later},
        {**base, "tx_hash": "0x" + "2" * 64, "block_time": earlier},
        {**usdc, "tx_hash": "0x" + "3" * 64, "token_symbol": "USDC", "block_time": later},
    ]
    silver, _ = classify(_payloads(spark, [json.dumps(c) for c in cases]), _prices(spark))
    price = {r["tx_hash"][2]: r["price_usd"] for r in silver.collect()}
    table = PriceTable({"ETH": ETH_PRICE})
    assert price["1"] == table.price("ETH", later) == 2650.0
    assert price["2"] == table.price("ETH", earlier) == 2600.0
    assert price["3"] == table.price("USDC", later) == 1.0


def test_missing_price_goes_to_quarantine_not_zero_value(spark) -> None:
    payload = (FIXTURES / "valid" / "wbtc_transfer.json").read_text(encoding="utf-8")
    only_eth = _prices(spark, [("ETH", "2024-09-25", 2600.0)])
    silver, quarantine = classify(_payloads(spark, [payload]), only_eth)
    assert silver.count() == 0
    assert [r["reason"] for r in quarantine.collect()] == ["missing_price"]


@pytest.mark.parametrize(
    ("amount_raw", "decimals", "expected"),
    [("1", 18, "0.000000000000000001"), ("15000000000000", 6, "15000000"), ("7", 0, "7")],
)
def test_amount_is_exact_decimal(spark, amount_raw, decimals, expected) -> None:
    raw = json.loads((FIXTURES / "valid" / "usdt_cex_dump.json").read_text(encoding="utf-8"))
    raw.update(amount_raw=amount_raw, decimals=decimals)
    silver, _ = classify(_payloads(spark, [json.dumps(raw)]), _prices(spark))
    assert silver.first()["amount"] == Decimal(expected)


def test_empty_payload_is_missing_fields_and_duplicates_survive_classify(spark) -> None:
    """Payload rỗng không corrupt mà thiếu mọi field; classify giữ bản trùng (dedup ở sink)."""
    raw = (FIXTURES / "valid" / "usdt_cex_dump.json").read_text(encoding="utf-8")
    silver, quarantine = classify(_payloads(spark, ["", raw, raw]), _prices(spark))
    assert silver.count() == 2
    assert [(r["reason"], r["payload"]) for r in quarantine.collect()] == [
        ("missing_required_field", "")
    ]
