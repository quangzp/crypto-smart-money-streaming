"""Golden fixture của Data API contract v1 phải đủ các trường bắt buộc."""

import json
from pathlib import Path

FIXTURE = Path(__file__).parent / "fixtures" / "data_api_v1" / "sample_window.json"

ENVELOPE_KEYS = {
    "schema_version",
    "chain_id",
    "address",
    "from_block",
    "to_block",
    "transfers",
    "next_cursor",
}
TRANSFER_KEYS = {
    "tx_hash",
    "log_index",
    "block_number",
    "block_time",
    "from_address",
    "to_address",
    "token_symbol",
    "token_address",
    "amount_raw",
    "decimals",
}


def test_envelope_has_contract_keys() -> None:
    envelope = json.loads(FIXTURE.read_text(encoding="utf-8"))
    assert set(envelope) >= ENVELOPE_KEYS
    assert envelope["schema_version"] == "v1"
    assert envelope["chain_id"] == 1


def test_transfers_have_contract_keys_in_order() -> None:
    envelope = json.loads(FIXTURE.read_text(encoding="utf-8"))
    transfers = envelope["transfers"]
    assert transfers, "golden fixture must contain at least one transfer"
    for transfer in transfers:
        assert set(transfer) >= TRANSFER_KEYS
    blocks = [transfer["block_number"] for transfer in transfers]
    assert blocks == sorted(blocks), "event-time ordering must be ascending"
