"""Chế độ demo: dựng MemoryRepository từ SQLite của simulator + dữ liệu thị trường thật (Binance).

Đi tắt Kafka/Spark/Cassandra nhưng dùng ĐÚNG quality gate (``ingest.quality``) và công thức
(``metrics.core``) như pipeline thật → frontend/API phát triển được trên laptop không cần cluster,
và số liệu demo khớp định nghĩa của hệ thống chính.

    python -m smplatform.serve --demo simulator/simulator.db
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections import defaultdict
from pathlib import Path

from smplatform.ingest.quality import Rejected, to_transfer
from smplatform.labels import LabelRegistry
from smplatform.market import BinanceClient, MarketPoint, PriceBook
from smplatform.metrics.core import (
    Points,
    alerts,
    compute_points,
    enrich,
    load_baselines,
    wallet_views,
)
from smplatform.serve.repository import MemoryRepository

log = logging.getLogger("demo")
CACHE = Path(__file__).resolve().parents[4] / ".cache" / "demo"


def _market(start: int, end: int, offline: bool) -> list[MarketPoint]:
    CACHE.mkdir(parents=True, exist_ok=True)
    path = CACHE / f"market-{start // 86400}-{end // 86400}.json"
    if path.exists():
        return [MarketPoint(**p) for p in json.loads(path.read_text())]
    if offline:
        return []
    client = BinanceClient()
    points = client.price_points(start, end) + client.price_points(start, end, "BTCUSDT")
    points += client.funding_points(start, end)
    points += client.open_interest_points() + client.taker_ratio_points()
    path.write_text(json.dumps([p.__dict__ for p in points]))
    return points


def _price_book(market: list[MarketPoint]) -> PriceBook:
    book = PriceBook()
    for token, symbol in (("ETH", "ETHUSDT"), ("WBTC", "BTCUSDT")):
        series = [(p.ts, p.value) for p in market if p.metric == "price" and p.symbol == symbol]
        if series:
            book.add(token, series)
    if "ETH" not in book.series:  # offline: giá cố định để vẫn chạy được (ghi rõ trong log)
        log.warning("không có giá Binance — dùng giá cố định ETH=2500, WBTC=60000 (offline)")
        book.add("ETH", [(0, 2500.0)])
        book.add("WBTC", [(0, 60000.0)])
    return book


def load(
    db_path: str | Path, labels: LabelRegistry, offline: bool = False
) -> tuple[MemoryRepository, dict]:
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    rows = [
        dict(r) for r in conn.execute("SELECT * FROM transfers ORDER BY block_number, log_index")
    ]
    # Nguồn: có kịch bản market_synthetic → dữ liệu tổng hợp; có raw Etherscan → crawl thật
    synthetic = conn.execute(
        "SELECT COUNT(*) FROM scenarios WHERE scenario_id = 'market_synthetic'"
    ).fetchone()[0]
    crawled = conn.execute("SELECT COUNT(*) FROM raw_etherscan").fetchone()[0]
    conn.close()
    kinds = {"synthetic": bool(synthetic), "etherscan": bool(crawled)}
    data_source = (
        "mixed" if all(kinds.values()) else next((k for k, v in kinds.items() if v), "etherscan")
    )
    if not rows:
        raise SystemExit(f"{db_path} chưa có transfer — chạy simulator backfill hoặc seeding trước")
    start, end = rows[0]["block_time"], rows[-1]["block_time"]

    market = _market(start - 7 * 86400, end + 3600, offline)
    prices = _price_book(market)
    valid, rejected = [], defaultdict(int)
    for raw in rows:
        result = to_transfer(raw, prices, source="replay")
        if isinstance(result, Rejected):
            rejected[result.reasons[0].split(":")[0]] += 1
        else:
            valid.append(result)

    events = enrich(valid, labels)
    baselines = load_baselines()
    points: Points = compute_points(events, token="ETH", baselines=baselines)
    for p in market:
        if p.symbol == "ETHUSDT":
            points.setdefault((p.metric, "all", "1h"), {})[p.ts - p.ts % 3600] = p.value
    repo = MemoryRepository(
        points,
        alerts([e for e in events if e.token == "ETH"]),
        wallet_views(events, labels),
        reserve_relative=not baselines,
    )
    stats = {
        "data_source": data_source,
        "rows": len(rows),
        "valid": len(valid),
        "rejected": dict(rejected),
        "events": len(events),
        "from": start,
        "to": end,
        "market_points": len(market),
    }
    log.info("demo: %s", stats)
    return repo, stats
