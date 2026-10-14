from pathlib import Path

import pytest

from smplatform.core.transfer import InvalidTransferError, parse_transfer

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_v1"
INVALID = sorted((FIXTURES / "invalid").glob("*.json"))


@pytest.mark.parametrize("path", INVALID, ids=lambda p: p.stem)
def test_invalid_fixture_is_rejected_with_reason(path: Path) -> None:
    with pytest.raises(InvalidTransferError) as excinfo:
        parse_transfer(path.read_text())
    assert excinfo.value.reasons
    assert all(reason.strip() for reason in excinfo.value.reasons)


def test_rejection_message_names_the_field() -> None:
    with pytest.raises(InvalidTransferError) as excinfo:
        parse_transfer((FIXTURES / "invalid" / "missing_block_time.json").read_text())
    assert any("block_time" in reason for reason in excinfo.value.reasons)


def test_float_amount_is_rejected() -> None:
    raw = (
        (FIXTURES / "valid" / "usdt_cex_dump.json")
        .read_text()
        .replace('"amount": "15000000.0"', '"amount": 15000000.0')
    )
    with pytest.raises(InvalidTransferError):
        parse_transfer(raw)
