import httpx
import pytest
from conftest import BINANCE_HOT, RETAIL

from smplatform.ingest.poller import (
    DataApiClient,
    MemoryCursorStore,
    MemorySink,
    Poller,
    PollerConfig,
    in_shard,
)
from smplatform.ingest.quality import Rejected, to_transfer
from smplatform.market import PriceBook
from smplatform.resilience import CircuitBreaker, CircuitOpenError

TX = "0x" + "ab" * 32


def raw(n: int = 0, **kw) -> dict:
    base = {
        "tx_hash": "0x" + f"{n:064x}",
        "log_index": 0,
        "block_number": 100 + n,
        "block_time": 1_790_000_000 + n,
        "from_address": RETAIL,
        "to_address": BINANCE_HOT,
        "token_symbol": "ETH",
        "token_address": None,
        "amount_raw": "1500000000000000000",
        "decimals": 18,
    }
    return {**base, **kw}


@pytest.fixture
def prices() -> PriceBook:
    book = PriceBook()
    book.add("ETH", [(1_789_999_200, 2000.0), (1_790_002_800, 2100.0)])
    return book


def test_quality_valid_row_gets_amount_and_usd(prices):
    t = to_transfer(raw(), prices)
    assert t["amount"] == "1.5" and t["value_usd"] == 3000.0 and t["schema_version"] == "v1"


@pytest.mark.parametrize(
    ("override", "reason"),
    [
        ({"to_address": None}, "contract_creation"),
        ({"token_symbol": "DOGE"}, "token_not_whitelisted"),
        ({"amount_raw": "0"}, "greater_than"),
        ({"tx_hash": "0xBAD"}, "string_pattern_mismatch"),
    ],
)
def test_quality_rejections(prices, override, reason):
    result = to_transfer(raw(**override), prices)
    assert isinstance(result, Rejected) and any(reason in r for r in result.reasons)


def test_quality_missing_price_goes_to_dlq():
    result = to_transfer(
        raw(token_symbol="WBTC", token_address="0x" + "11" * 20, decimals=8), PriceBook()
    )
    assert isinstance(result, Rejected) and "missing_price" in result.reasons[0]


def _api(pages: dict[int, dict], head: int = 105) -> DataApiClient:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/head":
            return httpx.Response(200, json={"head_block": head})
        return httpx.Response(200, json=pages[int(request.url.params["from_block"])])

    return DataApiClient("http://sim", httpx.Client(transport=httpx.MockTransport(handler)))


def test_poller_paginates_dedups_routes_dlq_and_advances_cursor(prices):
    pages = {
        0: {"transfers": [raw(0), raw(1)], "next_cursor": 101},
        101: {
            "transfers": [raw(1), raw(2, to_address=None)],
            "next_cursor": None,
        },  # raw(1) trùng do phân trang
    }
    sink, cursors = MemorySink(), MemoryCursorStore()
    poller = Poller(
        PollerConfig(addresses=[RETAIL], start_block=0), _api(pages), sink, cursors, prices
    )
    totals = poller.run_once()
    assert totals["valid"] == 2 and totals["rejected"] == 1
    topics = [m[0] for m in sink.messages]
    assert topics.count("transfers.v1") == 2 and topics.count("transfers.v1.dlq") == 1
    assert all(key == RETAIL for _, key, _ in sink.messages)  # key = address
    assert cursors.get(RETAIL) == 106  # head + 1


def test_shards_partition_addresses_disjointly():
    addrs = [f"0x{i:040x}" for i in range(200)]
    owners = [sum(in_shard(a, i, 3) for i in range(3)) for a in addrs]
    assert owners == [1] * 200


def test_circuit_breaker_opens_then_half_opens():
    now = {"t": 0.0}
    cb = CircuitBreaker("x", failure_threshold=2, reset_after=10, clock=lambda: now["t"])

    def boom():
        raise httpx.ConnectError("down")

    for _ in range(2):
        with pytest.raises(httpx.ConnectError):
            cb.call(boom)
    with pytest.raises(CircuitOpenError):
        cb.call(lambda: 1)
    now["t"] = 11
    assert cb.state == "half_open" and cb.call(lambda: 1) == 1 and cb.state == "closed"
