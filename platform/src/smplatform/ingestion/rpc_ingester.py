from __future__ import annotations

import contextlib
import functools
import json
import logging
import os
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

import httpx
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential

from smplatform.core.pricing import PriceBook
from smplatform.core.quality import Rejected, to_transfer
from smplatform.core.transfer import TOKEN_CONTRACTS
from smplatform.infra.config import load_registry
from smplatform.infra.resilience import CircuitBreaker, CircuitOpenError
from smplatform.ingestion.adapters.cursor_store import MemoryCursorStore, RedisCursorStore
from smplatform.ingestion.adapters.sink import KafkaSink
from smplatform.ingestion.ports import CursorStore, Sink

log = logging.getLogger("rpc_ingester")

TRANSFER_TOPIC0 = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
TOKEN_DECIMALS = {"USDT": 6, "USDC": 6, "WBTC": 8}
SYMBOL_BY_CONTRACT = {addr: sym for sym, addr in TOKEN_CONTRACTS.items()}
CURSOR_KEY = "rpc:last_block"


@dataclass
class RpcConfig:
    api_key: str = field(default_factory=lambda: os.environ.get("INFURA_API_KEY", ""))
    network: str = os.environ.get("INFURA_NETWORK", "mainnet")
    kafka_bootstrap: str = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    topic: str = os.environ.get("TOPIC", "transfers.v1")
    dlq_topic: str = os.environ.get("DLQ_TOPIC", "transfers.v1.dlq")
    redis_url: str = os.environ.get("REDIS_URL", "")
    confirmations: int = int(os.environ.get("RPC_CONFIRMATIONS", "2"))
    max_blocks_per_cycle: int = int(os.environ.get("RPC_MAX_BLOCKS_PER_CYCLE", "25"))
    start_block: int = int(os.environ.get("RPC_START_BLOCK", "0"))
    poll_interval_s: float = float(os.environ.get("RPC_POLL_INTERVAL_S", "6"))
    ws_idle_timeout_s: float = float(os.environ.get("RPC_WS_IDLE_TIMEOUT_S", "30"))
    price_refresh_s: float = float(os.environ.get("RPC_PRICE_REFRESH_S", "300"))
    watch_all: bool = os.environ.get("RPC_WATCH_ALL", "0") == "1"
    metrics_port: int = int(os.environ.get("METRICS_PORT", "9109"))

    @property
    def http_url(self) -> str:
        return f"https://{self.network}.infura.io/v3/{self.api_key}"

    @property
    def ws_url(self) -> str:
        return f"wss://{self.network}.infura.io/ws/v3/{self.api_key}"


class RpcError(RuntimeError):
    pass


class RpcTransportError(RpcError):
    def __init__(self, message: str, retryable: bool) -> None:
        super().__init__(message)
        self.retryable = retryable


_rpc_retry = retry(
    retry=retry_if_exception(lambda e: isinstance(e, RpcTransportError) and e.retryable),
    wait=wait_exponential(multiplier=0.5, min=0.5, max=10),
    stop=stop_after_attempt(4),
    reraise=True,
)


def _too_many_results(exc: Exception) -> bool:
    text = str(exc).lower()
    return "more than" in text and "results" in text or "limit exceeded" in text


class RpcClient:
    """JSON-RPC qua HTTP. Lỗi httpx chứa URL (có API key) nên luôn được bọc lại, không để lộ."""

    def __init__(self, url: str, client: httpx.Client | None = None) -> None:
        self._url = url
        self._http = client or httpx.Client(timeout=20.0)
        self._id = 0
        self.breaker = CircuitBreaker("rpc", failure_threshold=5, reset_after=20)

    @_rpc_retry
    def call(self, method: str, params: list) -> object:
        def post() -> object:
            self._id += 1
            payload = {"jsonrpc": "2.0", "id": self._id, "method": method, "params": params}
            try:
                resp = self._http.post(self._url, json=payload)
                resp.raise_for_status()
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                raise RpcTransportError(f"HTTP {status}", status == 429 or status >= 500) from None
            except httpx.TransportError as exc:
                raise RpcTransportError(type(exc).__name__, True) from None
            body = resp.json()
            if "error" in body:
                raise RpcError(f"{method}: {body['error'].get('message', body['error'])}")
            return body["result"]

        return self.breaker.call(post)

    def block_number(self) -> int:
        return int(self.call("eth_blockNumber", []), 16)

    def get_block(self, number: int) -> dict:
        block = self.call("eth_getBlockByNumber", [hex(number), True])
        if block is None:
            raise RpcError(f"block {number} chưa có")
        return block

    def get_transfer_logs(self, from_block: int, to_block: int) -> list[dict]:
        try:
            return self.call(
                "eth_getLogs",
                [
                    {
                        "fromBlock": hex(from_block),
                        "toBlock": hex(to_block),
                        "address": list(TOKEN_CONTRACTS.values()),
                        "topics": [TRANSFER_TOPIC0],
                    }
                ],
            )
        except RpcError as exc:
            if from_block >= to_block or not _too_many_results(exc):
                raise
        mid = (from_block + to_block) // 2
        return self.get_transfer_logs(from_block, mid) + self.get_transfer_logs(mid + 1, to_block)


def _address_from_topic(topic: str) -> str:
    return "0x" + topic[-40:].lower()


def extract_transfers(block: dict, logs: Iterable[dict], watched: set[str] | None) -> list[dict]:
    """Chuyển block + log ERC-20 thành bản ghi thô cùng hình dạng với Data API v1.

    ETH gốc dùng log_index = 0 (cùng quy ước backfill Etherscan) để khóa dedup
    tx_hash:log_index khớp giữa nguồn rpc và replay. watched=None nghĩa là lấy tất cả.
    """
    number = int(block["number"], 16)
    block_time = int(block["timestamp"], 16)

    def relevant(frm: str, to: str | None) -> bool:
        return watched is None or frm in watched or (to is not None and to in watched)

    rows: list[dict] = []
    for tx in block["transactions"]:
        value = int(tx["value"], 16)
        if value == 0:
            continue
        frm = tx["from"].lower()
        to = tx["to"].lower() if tx.get("to") else None
        if relevant(frm, to):
            rows.append(
                {
                    "tx_hash": tx["hash"].lower(),
                    "log_index": 0,
                    "block_number": number,
                    "block_time": block_time,
                    "from_address": frm,
                    "to_address": to,
                    "token_symbol": "ETH",
                    "token_address": None,
                    "amount_raw": str(value),
                    "decimals": 18,
                }
            )
    for entry in logs:
        topics = entry["topics"]
        if len(topics) != 3 or int(entry["blockNumber"], 16) != number:
            continue  # 4 topic = ERC-721; log của block khác trong cùng khoảng
        data = entry["data"]
        if data in ("0x", ""):
            continue
        contract = entry["address"].lower()
        symbol = SYMBOL_BY_CONTRACT.get(contract)
        if symbol is None:
            continue
        frm, to = _address_from_topic(topics[1]), _address_from_topic(topics[2])
        if relevant(frm, to):
            rows.append(
                {
                    "tx_hash": entry["transactionHash"].lower(),
                    "log_index": int(entry["logIndex"], 16),
                    "block_number": number,
                    "block_time": block_time,
                    "from_address": frm,
                    "to_address": to,
                    "token_symbol": symbol,
                    "token_address": contract,
                    "amount_raw": str(int(data, 16)),
                    "decimals": TOKEN_DECIMALS[symbol],
                }
            )
    return rows


@functools.lru_cache(maxsize=1)
def _instruments() -> tuple | None:
    try:
        from prometheus_client import Counter, Gauge
    except ImportError:  # pragma: no cover
        return None
    return (
        Counter("rpc_records_total", "Bản ghi đã xử lý", ["result"]),
        Gauge("rpc_lag_blocks", "Khoảng cách head - block đã xử lý"),
        Counter("rpc_errors_total", "Lỗi gọi RPC", ["kind"]),
        Gauge("rpc_last_block", "Block gần nhất đã đẩy vào Kafka"),
    )


class RpcMetrics:
    def __init__(self) -> None:
        self.records, self.lag, self.errors, self.head = _instruments() or (None,) * 4

    def inc(self, metric, label: str, n: int = 1) -> None:
        if metric is not None:
            metric.labels(label).inc(n)

    def set(self, metric, value: float) -> None:
        if metric is not None:
            metric.set(value)


class RpcIngester:
    def __init__(
        self,
        cfg: RpcConfig,
        rpc: RpcClient,
        sink: Sink,
        cursors: CursorStore,
        prices: PriceBook,
        watched: set[str] | None,
        metrics: RpcMetrics | None = None,
    ) -> None:
        self.cfg = cfg
        self.rpc = rpc
        self.sink = sink
        self.cursors = cursors
        self.prices = prices
        self.watched = watched
        self.metrics = metrics or RpcMetrics()

    def _key(self, raw: dict) -> str:
        frm, to = raw["from_address"], raw["to_address"]
        if self.watched is None or frm in self.watched or to is None:
            return frm
        return to

    def process_range(self, from_block: int, to_block: int) -> tuple[int, int]:
        blocks = [self.rpc.get_block(n) for n in range(from_block, to_block + 1)]
        logs = self.rpc.get_transfer_logs(from_block, to_block)
        ok = bad = 0
        for block in blocks:
            for raw in extract_transfers(block, logs, self.watched):
                result = to_transfer(raw, self.prices, source="rpc")
                if isinstance(result, Rejected):
                    self.sink.send(
                        self.cfg.dlq_topic, self._key(raw), result.to_record(raw["from_address"])
                    )
                    bad += 1
                else:
                    self.sink.send(self.cfg.topic, self._key(raw), result)
                    ok += 1
        self.sink.flush()
        self.cursors.set(CURSOR_KEY, to_block)
        self.metrics.inc(self.metrics.records, "valid", ok)
        self.metrics.inc(self.metrics.records, "rejected", bad)
        self.metrics.set(self.metrics.head, to_block)
        return ok, bad

    def sync_to(self, head: int) -> dict:
        """Xử lý các block đã đủ số confirmation, tối đa max_blocks_per_cycle mỗi lần gọi."""
        safe = head - self.cfg.confirmations
        last = self.cursors.get(CURSOR_KEY)
        if last is None:
            last = max(self.cfg.start_block - 1, safe - 1)
        totals = {"valid": 0, "rejected": 0, "blocks": 0}
        while last < safe:
            end = min(last + self.cfg.max_blocks_per_cycle, safe)
            ok, bad = self.process_range(last + 1, end)
            totals["valid"] += ok
            totals["rejected"] += bad
            totals["blocks"] += end - last
            last = end
        self.metrics.set(self.metrics.lag, max(head - last, 0))
        return totals

    def run_forever(self, heads: HeadSource) -> None:
        log.info(
            "rpc ingester: %s địa chỉ theo dõi",
            "tất cả" if self.watched is None else len(self.watched),
        )
        while True:
            try:
                totals = self.sync_to(heads.next_head())
                if totals["blocks"]:
                    log.info("đồng bộ: %s", totals)
            except CircuitOpenError:
                self.metrics.inc(self.metrics.errors, "circuit_open")
                time.sleep(self.cfg.poll_interval_s)
            except RpcError as exc:
                self.metrics.inc(self.metrics.errors, type(exc).__name__)
                log.warning("rpc lỗi: %s", exc)
                time.sleep(self.cfg.poll_interval_s)
            except Exception as exc:
                log.error("vòng đồng bộ thất bại: %s", type(exc).__name__)
                time.sleep(self.cfg.poll_interval_s)


class HeadSource:
    """WebSocket eth_subscribe(newHeads) để được đẩy block mới; tự rơi về poll HTTP khi WS lỗi."""

    def __init__(
        self, cfg: RpcConfig, rpc: RpcClient, on_tick: Callable[[], None] | None = None
    ) -> None:
        self.cfg = cfg
        self.rpc = rpc
        self._on_tick = on_tick
        self._ws = None
        self._retry_at = 0.0

    def _connect(self) -> None:
        from websockets.sync.client import connect

        ws = connect(self.cfg.ws_url, open_timeout=10)
        ws.send(
            json.dumps(
                {"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe", "params": ["newHeads"]}
            )
        )
        self._ws = ws

    def _close(self) -> None:
        if self._ws is not None:
            with contextlib.suppress(Exception):
                self._ws.close()
            self._ws = None

    def next_head(self) -> int:
        if self._on_tick is not None:
            self._on_tick()
        if self._ws is None and time.monotonic() >= self._retry_at:
            try:
                self._connect()
                log.info("đã nối WebSocket newHeads")
            except Exception as exc:  # noqa: BLE001 — thông điệp lỗi có thể chứa URL + key
                log.warning("WebSocket không nối được (%s) — poll HTTP", type(exc).__name__)
                self._retry_at = time.monotonic() + 30
        if self._ws is not None:
            try:
                while True:
                    msg = json.loads(self._ws.recv(timeout=self.cfg.ws_idle_timeout_s))
                    params = msg.get("params")
                    if params:
                        return int(params["result"]["number"], 16)
            except Exception as exc:  # noqa: BLE001
                log.warning("WebSocket gián đoạn (%s) — poll HTTP", type(exc).__name__)
                self._close()
                self._retry_at = time.monotonic() + 5
        time.sleep(self.cfg.poll_interval_s)
        return self.rpc.block_number()


def make_price_refresher(
    prices: PriceBook, every_s: float, now: Callable[[], float] = time.monotonic
) -> Callable[[], None]:
    """Giá Binance tải một lần sẽ cũ dần khi chạy liên tục — làm mới định kỳ, lỗi thì giữ bản cũ."""
    from smplatform.infra.clients.binance import BinanceClient, price_book_from_binance

    state = {"at": now()}

    def refresh() -> None:
        if now() - state["at"] < every_s:
            return
        state["at"] = now()
        try:
            wall = int(time.time())
            fresh = price_book_from_binance(BinanceClient(), wall - 6 * 3600, wall)
        except Exception as exc:  # noqa: BLE001
            log.warning("làm mới giá thất bại: %s", type(exc).__name__)
            return
        prices.series.update(fresh.series)

    return refresh


def main(argv: Iterable[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # httpx in URL đầy đủ (có API key) ở INFO
    cfg = RpcConfig()
    if not cfg.api_key:
        raise SystemExit("Thiếu INFURA_API_KEY trong môi trường (.env hoặc K8s Secret)")
    from prometheus_client import start_http_server

    from smplatform.infra.redis import configured
    from smplatform.ingestion.poller import build_price_book

    start_http_server(cfg.metrics_port)
    cursors: CursorStore = RedisCursorStore(cfg.redis_url) if configured() else MemoryCursorStore()
    rpc = RpcClient(cfg.http_url)
    prices = build_price_book()
    refresh = make_price_refresher(prices, cfg.price_refresh_s)
    watched = None if cfg.watch_all else set(load_registry().addresses())
    ingester = RpcIngester(cfg, rpc, KafkaSink(cfg.kafka_bootstrap), cursors, prices, watched)
    ingester.run_forever(HeadSource(cfg, rpc, on_tick=refresh))


if __name__ == "__main__":
    main()
