import json
from pathlib import Path

import pytest

from smplatform.core.transfer import parse_transfer

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_v1"
VALID = sorted((FIXTURES / "valid").glob("*.json"))


@pytest.mark.parametrize("path", VALID, ids=lambda p: p.stem)
def test_valid_fixture_parses(path: Path) -> None:
    transfer = parse_transfer(path.read_text())
    assert transfer.schema_version == "v1"


def test_usdt_dump_fields() -> None:
    transfer = parse_transfer((FIXTURES / "valid" / "usdt_cex_dump.json").read_text())
    assert transfer.token_symbol == "USDT"
    assert transfer.dedup_key == f"{transfer.tx_hash}:{transfer.log_index}"
    assert transfer.value_usd == 15000000.0


def test_native_eth_has_no_token_address() -> None:
    transfer = parse_transfer((FIXTURES / "valid" / "eth_native_transfer.json").read_text())
    assert transfer.token_address is None
    assert transfer.log_index == 0


def test_contract_creation_parses_and_flags() -> None:
    transfer = parse_transfer((FIXTURES / "valid" / "contract_creation_to_null.json").read_text())
    assert transfer.is_contract_creation


@pytest.mark.parametrize("path", VALID, ids=lambda p: p.stem)
def test_json_round_trip_is_stable(path: Path) -> None:
    transfer = parse_transfer(path.read_text())
    reparsed = parse_transfer(transfer.model_dump_json())
    assert reparsed == transfer


def test_amount_is_serialized_as_decimal_string() -> None:
    transfer = parse_transfer((FIXTURES / "valid" / "usdt_cex_dump.json").read_text())
    payload = json.loads(transfer.model_dump_json())
    assert isinstance(payload["amount"], str)
    assert payload["amount"] == "15000000.0"
