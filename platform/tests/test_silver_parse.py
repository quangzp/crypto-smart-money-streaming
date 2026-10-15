"""Parse/validation stream vs golden fixtures Transfer v1 (T2.3)."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from smplatform.batch.silver.schema import classify, parse_json
from smplatform.contracts.transfer import parse_transfer

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_v1"

# file → reason kỳ vọng (từ _validation_rules)
INVALID_REASONS = {
    "bad_amount_raw.json": "bad_amount_raw",
    "bad_source.json": "unknown_source",
    "bad_token_symbol.json": "unknown_token_symbol",
    "erc20_missing_token_address.json": "token_address_mismatch",
    "eth_with_token_address.json": "token_address_mismatch",
    "missing_block_time.json": "missing_required_field",
    "negative_value_usd.json": "negative_value_usd",
    "null_from_address.json": "missing_required_field",
    "unknown_field.json": "unexpected_field",
    "uppercase_tx_hash.json": "bad_tx_hash",
    "wrong_schema_version.json": "wrong_schema_version",
    "zero_amount.json": "amount_must_be_positive",
}

VALID_FILES = (
    "contract_creation_to_null.json",
    "eth_native_transfer.json",
    "usdt_cex_dump.json",
    "wbtc_transfer.json",
)


def _payload_df(spark, payloads: list[str]):
    return spark.createDataFrame([(p,) for p in payloads], "payload string")


def test_valid_fixtures_become_silver_rows(spark):
    payloads = [(FIXTURES / "valid" / name).read_text(encoding="utf-8") for name in VALID_FILES]
    valid, invalid = classify(parse_json(_payload_df(spark, payloads)))
    assert invalid.count() == 0
    rows = {r["dedup_key"]: r for r in valid.collect()}
    assert len(rows) == len(VALID_FILES)
    for raw in payloads:
        transfer = parse_transfer(raw)
        row = rows[transfer.dedup_key]
        assert row["tx_hash"] == transfer.tx_hash
        assert row["log_index"] == transfer.log_index
        assert row["from_address"] == transfer.from_address
        assert row["to_address"] == transfer.to_address
        assert row["token_symbol"] == transfer.token_symbol
        assert row["amount"] == Decimal(transfer.amount)  # cast decimal128(38,18)
        assert row["price_usd"] == pytest.approx(transfer.price_usd)
        assert row["value_usd"] == pytest.approx(transfer.value_usd)
        expected_date = datetime.fromtimestamp(transfer.block_time, tz=UTC).date().isoformat()
        assert row["date"] == expected_date


def test_invalid_fixtures_quarantined_with_reason(spark):
    cases = [
        (name, (FIXTURES / "invalid" / name).read_text(encoding="utf-8"))
        for name in INVALID_REASONS
    ]
    payloads = [raw for _, raw in cases]
    valid, invalid = classify(parse_json(_payload_df(spark, payloads)))
    assert valid.count() == 0
    by_payload = {r["payload"]: r for r in invalid.collect()}
    assert len(by_payload) == len(INVALID_REASONS)
    for name, raw in cases:
        row = by_payload[raw]
        assert row["reason"] == INVALID_REASONS[name], name
        assert row["payload"] == raw, name
        assert row["quarantine_key"]


def test_corrupt_json_goes_to_quarantine(spark):
    malformed = '{"schema_version": "v1", not json'
    empty = ""
    valid, invalid = classify(parse_json(_payload_df(spark, [malformed, empty])))
    assert valid.count() == 0
    by_payload = {r["payload"]: r for r in invalid.collect()}
    assert by_payload[malformed]["reason"] == "invalid_json_or_schema"
    # payload rỗng không corrupt mà thiếu mọi field → reason theo thiếu field
    assert by_payload[empty]["reason"] == "missing_required_field"
    assert all(r["quarantine_key"] for r in by_payload.values())


def test_duplicate_dedup_key_within_batch_collapses_in_sink(spark):
    # classify giữ nguyên 2 row — dedup là trách nhiệm của sink (write_batch)
    raw = (FIXTURES / "valid" / "usdt_cex_dump.json").read_text(encoding="utf-8")
    valid, _ = classify(parse_json(_payload_df(spark, [raw, raw])))
    assert valid.count() == 2
