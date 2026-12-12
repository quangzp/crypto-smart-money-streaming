import httpx
import pytest
from conftest import BINANCE_HOT, RETAIL

from smplatform.core.pricing import PriceBook
from smplatform.core.quality import Rejected, to_transfer
from smplatform.core.transfer import TOKEN_CONTRACTS
from smplatform.infra.resilience import CircuitBreaker, CircuitOpenError
from smplatform.ingestion.adapters.cursor_store import MemoryCursorStore
from smplatform.ingestion.adapters.data_api import DataApiClient
from smplatform.ingestion.adapters.membership import RedisMembership
from smplatform.ingestion.adapters.sink import MemorySink
from smplatform.ingestion.poller import Metrics, Poller, PollerConfig, in_shard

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
        raw(token_symbol="WBTC", token_address=TOKEN_CONTRACTS["WBTC"], decimals=8), PriceBook()
    )
    assert isinstance(result, Rejected) and "missing_price" in result.reasons[0]


def test_quality_rejects_fake_token_with_whitelisted_symbol(prices):
    fake = raw(token_symbol="USDC", token_address="0xf6bee980fa3611036403471be08afc543b7f79c2")
    result = to_transfer(fake, prices)
    assert isinstance(result, Rejected) and "token_contract_mismatch" in result.reasons[0]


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
        },
    }
    sink, cursors = MemorySink(), MemoryCursorStore()
    poller = Poller(
        PollerConfig(addresses=[RETAIL], start_block=0), _api(pages), sink, cursors, prices
    )
    totals = poller.run_once()
    assert totals["valid"] == 2 and totals["rejected"] == 1
    topics = [m[0] for m in sink.messages]
    assert topics.count("transfers.v1") == 2 and topics.count("transfers.v1.dlq") == 1
    assert all(key == RETAIL for _, key, _ in sink.messages)
    assert cursors.get(RETAIL) == 106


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


class FakeRedis:
    def __init__(self) -> None:
        self.keys: dict[str, str] = {}

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.keys[key] = value

    def delete(self, key: str) -> None:
        self.keys.pop(key, None)

    def scan_iter(self, match: str):
        prefix = match.rstrip("*")
        return [k for k in list(self.keys) if k.startswith(prefix)]


class NoMetrics(Metrics):
    def __init__(self) -> None:
        self.records = self.lag = self.errors = self.cycle = None


def _pollers(redis: FakeRedis, names: list[str], addrs: list[str]) -> list[Poller]:
    cfg = PollerConfig(addresses=addrs)
    return [
        Poller(
            cfg,
            None,
            None,
            MemoryCursorStore(),
            None,
            NoMetrics(),
            membership=RedisMembership(n, 30, redis),
        )
        for n in names
    ]


def _owners(pollers: list[Poller], addrs: list[str]) -> list[int]:
    return [sum(a in p.addresses for p in pollers) for a in addrs]


def test_pollers_reshard_when_scaling_up_and_down():
    addrs = [f"0x{i:040x}" for i in range(200)]
    redis = FakeRedis()
    pollers = _pollers(redis, ["poller-0", "poller-1"], addrs)
    for p in pollers:
        p.refresh_shard()
    assert _owners(pollers, addrs) == [1] * 200

    pollers += _pollers(redis, ["poller-2"], addrs)
    for p in pollers:
        p.refresh_shard()
    assert {p.shard for p in pollers} == {(0, 3), (1, 3), (2, 3)}
    assert _owners(pollers, addrs) == [1] * 200

    pollers[1].membership.leave()
    survivors = [pollers[0], pollers[2]]
    for p in survivors:
        p.refresh_shard()
    assert _owners(survivors, addrs) == [1] * 200


def test_poller_keeps_shard_when_membership_store_fails():
    addrs = [f"0x{i:040x}" for i in range(50)]
    redis = FakeRedis()
    poller = _pollers(redis, ["poller-0"], addrs)[0]
    assert poller.shard == (0, 1) and len(poller.addresses) == 50

    def broken():
        raise ConnectionError("redis down")

    poller.membership.shard = broken
    assert poller.refresh_shard() is False
    assert poller.shard == (0, 1) and len(poller.addresses) == 50


class FakeGauge:
    def __init__(self) -> None:
        self.values: list[float] = []

    def set(self, value: float) -> None:
        self.values.append(value)


class LagMetrics(NoMetrics):
    def __init__(self) -> None:
        super().__init__()
        self.lag, self.cycle, self.skipping = FakeGauge(), FakeGauge(), FakeGauge()


class SlowApi:
    def __init__(self, now: dict, head: int, seconds_per_address: float) -> None:
        self.now, self.head_block, self.cost = now, head, seconds_per_address

    def head(self) -> int:
        return self.head_block

    def transfers(self, address, from_block, to_block, limit) -> dict:
        self.now["t"] += self.cost
        return {"transfers": [], "next_cursor": None}


def test_lag_reports_backlog_during_long_cycle_and_ignores_skipped(prices):
    addrs = [f"0x{i:040x}" for i in range(3)]
    skipped = "0x" + "f" * 40
    now = {"t": 0.0}
    cursors = MemoryCursorStore()
    metrics = LagMetrics()
    poller = Poller(
        PollerConfig(addresses=[*addrs, skipped], start_block=0, interval_s=5),
        SlowApi(now, head=1000, seconds_per_address=4),
        MemorySink(),
        cursors,
        prices,
        metrics,
        clock=lambda: now["t"],
    )
    poller.skipping[skipped] = (1, 10_000.0)
    poller.run_once()
    assert metrics.lag.values[0] == 1001
    assert metrics.lag.values[-1] == 0
    assert all(cursors.get(a) == 1001 for a in addrs) and cursors.get(skipped) is None


def test_lag_stays_zero_when_cycle_is_fast(prices):
    now = {"t": 0.0}
    metrics = LagMetrics()
    poller = Poller(
        PollerConfig(addresses=[f"0x{i:040x}" for i in range(3)], start_block=0, interval_s=5),
        SlowApi(now, head=1000, seconds_per_address=0.01),
        MemorySink(),
        MemoryCursorStore(),
        prices,
        metrics,
        clock=lambda: now["t"],
    )
    poller.run_once()
    assert metrics.lag.values == [0]
