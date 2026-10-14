from __future__ import annotations

import logging
import os
import time

from smplatform.core.pricing import MarketPoint
from smplatform.infra.clients.binance import BinanceClient
from smplatform.infra.resilience import CircuitOpenError
from smplatform.ingestion.adapters.sink import KafkaSink
from smplatform.ingestion.ports import Sink

log = logging.getLogger("market-poller")
TOPIC = os.environ.get("MARKET_TOPIC", "market.v1")


def publish(sink: Sink, points: list[MarketPoint]) -> int:
    for p in points:
        sink.send(TOPIC, f"{p.symbol}:{p.metric}", p.to_record())
    sink.flush()
    return len(points)


def collect(client: BinanceClient, start_s: int, end_s: int, oi_limit: int) -> list[MarketPoint]:
    points = client.price_points(start_s, end_s)
    points += client.funding_points(start_s, end_s)
    points += client.open_interest_points(limit=oi_limit)
    points += client.taker_ratio_points(limit=oi_limit)
    return points


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    sink = KafkaSink(os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    client = BinanceClient()
    now = int(time.time())
    days = int(os.environ.get("BACKFILL_DAYS", "90"))
    n = publish(sink, collect(client, now - days * 86400, now, oi_limit=500))
    log.info("backfill %d ngày: %d điểm", days, n)
    interval = float(os.environ.get("POLL_INTERVAL_S", "60"))
    while True:
        time.sleep(interval)
        now = int(time.time())
        try:
            log.info(
                "cập nhật: %d điểm", publish(sink, collect(client, now - 3 * 3600, now, oi_limit=3))
            )
        except CircuitOpenError:
            log.warning("Binance circuit đang mở — bỏ qua vòng này")
        except Exception as exc:
            log.exception("vòng market lỗi: %s", exc)


if __name__ == "__main__":
    main()
