"""GĐ4 chịu lỗi dữ liệu — luồng Real-time đúng dưới lỗi (``tasks/fault-tolerance-plan.md``).

- D4 poller: một ví bị nguồn trả 4xx không chặn cả shard (trước đây 5 lần 422 mở circuit ⇒ ``break``
  ⇒ mọi ví khác dừng); ví lỗi bỏ tạm có backoff, cursor không tiến ⇒ không mất bản ghi.
- D4 mất offset Kafka: lô đọc ít dòng hơn số offset ⇒ đếm + log dải (``failOnDataLoss=false``
  trước đây nhảy qua im lặng).
- D9 stream: trùng trong lô và giữa hai lô ⇒ silver/alert duy nhất (I2); block về lệch thứ tự ⇒
  gold giống hệt (I3); bản ghi trễ quá watermark ⇒ netflow 10 phút bỏ và đếm, gold theo ngày đủ.
"""

from __future__ import annotations

import datetime as dt
import json
import random
from types import SimpleNamespace

import httpx
import pytest
from conftest import BINANCE_HOT, RETAIL, T0, WINTERMUTE, build_test_spark
from test_ingestion import raw

from smplatform.core.pricing import PriceBook
from smplatform.infra.resilience import CircuitBreaker, is_client_error, is_service_failure
from smplatform.ingestion.adapters.cursor_store import MemoryCursorStore
from smplatform.ingestion.adapters.data_api import DataApiClient
from smplatform.ingestion.adapters.sink import MemorySink
from smplatform.ingestion.poller import Poller, PollerConfig

BAD = "0x" + "dd" * 20  # ví nguồn không biết (seed lệch) ⇒ 422

# --------------------------------------------------------------------------- D4 poller


@pytest.fixture
def prices() -> PriceBook:
    book = PriceBook()
    book.add("ETH", [(1_789_999_200, 2000.0), (1_790_002_800, 2100.0)])
    return book


def _api(calls: list[str], bad_status: int = 422, head: int = 105) -> DataApiClient:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/head":
            return httpx.Response(200, json={"head_block": head})
        address = request.url.params["address"]
        calls.append(address)
        if address == BAD:
            return httpx.Response(bad_status, json={"detail": "unknown address"})
        return httpx.Response(200, json={"transfers": [raw(len(calls))], "next_cursor": None})

    return DataApiClient("http://sim", httpx.Client(transport=httpx.MockTransport(handler)))


def _poller(api, clock, prices, addresses):
    cfg = PollerConfig(addresses=addresses, start_block=0, skip_base_s=60, skip_max_s=600)
    cursors = MemoryCursorStore()
    return Poller(cfg, api, MemorySink(), cursors, prices, clock=clock), cursors


def test_bad_wallet_is_skipped_others_keep_flowing(prices):
    now = {"t": 0.0}
    calls: list[str] = []
    good = [f"0x{i:040x}" for i in range(1, 8)]
    poller, cursors = _poller(_api(calls), lambda: now["t"], prices, [BAD, *good])

    for cycle in range(6):  # trước D4: vòng 1–5 tích 5 lỗi 422 ⇒ circuit mở ⇒ shard đứng
        now["t"] = cycle * 1.0
        totals = poller.run_once()
        assert totals["failed_addresses"] == 0
    assert poller.api.breaker.state == "closed", "4xx không phải lỗi dịch vụ"
    assert all(cursors.get(a) == 106 for a in good), "ví khác vẫn được poll tới head"
    assert cursors.get(BAD) is None, "cursor ví lỗi không tiến ⇒ thử lại đúng từ chỗ dừng"
    assert calls.count(BAD) == 1, "đang bỏ tạm ⇒ không gọi lại trong thời gian chờ"
    assert totals["skipped_addresses"] == 1

    now["t"] = 61  # hết 60s ⇒ thử lại; vẫn lỗi ⇒ chờ gấp đôi
    poller.run_once()
    assert calls.count(BAD) == 2
    failures, retry_at = poller.skipping[BAD]
    assert (failures, retry_at) == (2, 61 + 120)


def test_server_errors_still_open_the_circuit(prices):
    calls: list[str] = []
    api = _api(calls, bad_status=503)
    api.breaker = CircuitBreaker("data-api", failure_threshold=2, is_failure=is_service_failure)
    poller, _ = _poller(api, lambda: 0.0, prices, [BAD])
    poller.run_once()
    assert api.breaker.state == "open", "5xx là lỗi dịch vụ ⇒ mạch vẫn mở để bảo vệ nguồn"
    assert BAD not in poller.skipping, "5xx không làm bỏ tạm ví (không phải lỗi của ví)"


def test_error_classification():
    def status(code: int) -> httpx.HTTPStatusError:
        request = httpx.Request("GET", "http://sim")
        return httpx.HTTPStatusError("x", request=request, response=httpx.Response(code))

    assert is_client_error(status(422)) and not is_service_failure(status(422))
    assert not is_client_error(status(429)) and is_service_failure(status(429)), "429 = quá tải"
    assert is_service_failure(status(500)) and is_service_failure(httpx.ConnectError("down"))


# --------------------------------------------------------------------------- D4 mất offset Kafka


def test_skipped_offsets_detects_retention_gap():
    from smplatform.processing.streaming.metrics import skipped_offsets

    start = json.dumps({"transfers.v1": {"0": 100, "1": 50}})
    end = json.dumps({"transfers.v1": {"0": 200, "1": 80}})
    skipped, ranges = skipped_offsets(start, end, rows=90)
    assert skipped == 40
    assert ranges == {"transfers.v1": [("0", 100, 200), ("1", 50, 80)]}
    assert skipped_offsets(start, end, rows=130)[0] == 0, "đủ dòng ⇒ không mất"
    assert skipped_offsets(None, end, rows=0)[0] == 0, "lô đầu: chưa có start"
    assert skipped_offsets('{"logOffset": 3}', '{"logOffset": 4}', rows=1)[0] == 0, "nguồn Delta"


def test_listener_counts_lost_offsets_and_late_rows():
    from smplatform.processing.streaming import metrics

    source = SimpleNamespace(
        startOffset=json.dumps({"transfers.v1": {"0": 0}}),
        endOffset=json.dumps({"transfers.v1": {"0": 1000}}),
        numInputRows=600,
    )
    progress = SimpleNamespace(
        name="bronze",
        batchId=7,
        sources=[source],
        stateOperators=[SimpleNamespace(numRowsDroppedByWatermark=3)],
    )
    lost = metrics.OFFSETS_SKIPPED.labels("bronze", "transfers.v1")
    late = metrics.LATE_ROWS_DROPPED.labels("bronze")
    before = (lost._value.get(), late._value.get())
    assert metrics.record_data_loss(progress) == 400
    assert (lost._value.get() - before[0], late._value.get() - before[1]) == (400, 3)


# --------------------------------------------------------------------------- D9 stream (Spark)


@pytest.fixture(scope="module")
def spark():
    s = build_test_spark()
    yield s
    s.stop()


@pytest.fixture
def labels(spark):
    return spark.createDataFrame(
        [(BINANCE_HOT, "Binance", "CEX"), (WINTERMUTE, "Wintermute", "FUND_MM")],
        "address string, entity_name string, entity_type string",
    )


def _rows(spark, items):
    """(n, nguồn, đích, ETH, ts, giây ingest) → DataFrame dạng ``parse_transfers``."""
    data = [
        (
            "0x" + f"{n:064x}",
            0,
            src,
            dst,
            "ETH",
            str(amt),
            float(amt),
            amt * 2000.0,
            dt.datetime.fromtimestamp(ts, dt.UTC),
            dt.datetime.fromtimestamp(ts, dt.UTC).date(),
            dt.datetime(2026, 1, 1, tzinfo=dt.UTC) + dt.timedelta(seconds=off),
        )
        for n, src, dst, amt, ts, off in items
    ]
    return spark.createDataFrame(
        data,
        "tx_hash string, log_index int, from_address string, to_address string, "
        "token_symbol string, amount string, amount_d double, value_usd double, ts timestamp, "
        "date date, ingest_ts timestamp",
    )


def _process(spark, root, labels, batches) -> dict[str, list]:
    """Chạy ``silver_gold.process`` của pipeline (rút gọn) qua từng lô; trả các bảng đã sắp xếp."""
    from smplatform.processing.common import gold
    from smplatform.processing.common.labels import enrich

    silver, p1h, p1d, alerts = (str(root / n) for n in ("silver", "1h", "1d", "alerts"))
    for items in batches:
        cleaned = gold.clean(_rows(spark, items)).localCheckpoint()
        new = gold.new_rows(spark, cleaned, silver).localCheckpoint()
        if not new.isEmpty():
            new.write.format("delta").mode("append").partitionBy("date").save(silver)
        dates = [r.date for r in cleaned.select("date").distinct().collect()]
        gold.refresh_metrics(spark, silver, dates, lambda df: enrich(df, labels), {}, (p1h, p1d))
        gold.merge_alerts(spark, alerts, gold.alert_rows(enrich(cleaned, labels)))

    def table(path, key):
        df = spark.read.format("delta").load(path)
        return sorted((tuple(r) for r in df.collect()), key=lambda r: tuple(map(str, r[:key])))

    return {
        "silver": sorted(
            (r.tx_hash, r.log_index)
            for r in spark.read.format("delta")
            .load(silver)
            .select("tx_hash", "log_index")
            .collect()
        ),
        "metrics_1h": table(p1h, 3),
        "metrics_1d": table(p1d, 3),
        "alerts": table(alerts, 4),
    }


EVENTS = [
    (1, WINTERMUTE, BINANCE_HOT, 600.0, T0 + 10, 0),  # $1.2M ⇒ alert
    (2, RETAIL, BINANCE_HOT, 5.0, T0 + 3_700, 0),
    (3, WINTERMUTE, BINANCE_HOT, 3_000.0, T0 + 86_400 + 5, 0),  # ngày sau, $6M ⇒ CRITICAL
    (4, RETAIL, BINANCE_HOT, 2.0, T0 + 86_400 + 7_300, 0),
    (5, BINANCE_HOT, RETAIL, 1.0, T0 + 2 * 86_400, 0),
]


def test_duplicates_within_and_across_batches_stay_unique(spark, tmp_path, labels):
    dup = [EVENTS[0], EVENTS[0], EVENTS[1]]  # trùng trong cùng lô
    replay = [EVENTS[0], EVENTS[1], EVENTS[2]]  # lô sau gửi lại (poller chạy lại từ cursor)
    out = _process(spark, tmp_path, labels, [dup, replay, [EVENTS[2], *EVENTS[3:]]])
    assert len(out["silver"]) == len(set(out["silver"])) == 5, "I2: silver không trùng"
    ids = [(r[2], r[3]) for r in out["alerts"]]
    assert len(ids) == len(set(ids)) == 2, "I2: alert không trùng"

    once = _process(spark, tmp_path / "once", labels, [EVENTS])
    assert out == once, "gửi trùng không đổi kết quả"


def test_out_of_order_arrival_gives_identical_gold(spark, tmp_path, labels):
    ordered = _process(spark, tmp_path / "ordered", labels, [[e] for e in EVENTS])
    shuffled = list(EVENTS)
    random.Random(7).shuffle(shuffled)
    assert [e[0] for e in shuffled] != [e[0] for e in EVENTS]
    reordered = _process(spark, tmp_path / "shuffled", labels, [shuffled[:2], shuffled[2:]])
    assert reordered == ordered, "I3: thứ tự đến không ảnh hưởng gold"


def _event(n: int, ts: int, amount: float = 1.0) -> str:
    return json.dumps(
        {
            "schema_version": "v1",
            "tx_hash": f"0x{n:064x}",
            "log_index": 0,
            "block_number": ts // 12,
            "block_time": ts,
            "from_address": RETAIL,
            "to_address": BINANCE_HOT,
            "token_symbol": "ETH",
            "token_address": None,
            "amount": str(amount),
            "amount_raw": "1",
            "price_usd": 2000.0,
            "value_usd": amount * 2000.0,
            "source": "test",
        }
    )


def test_late_beyond_watermark_dropped_from_10m_netflow_and_counted(spark, tmp_path, labels):
    from pyspark.sql import functions as F

    from smplatform.processing.common.schemas import parse_transfers
    from smplatform.processing.streaming.pipeline import netflow_10m

    src, ckpt = tmp_path / "in", str(tmp_path / "ckpt")
    src.mkdir()
    windows: dict[tuple, float] = {}

    def run_once() -> list[dict]:
        raw_lines = spark.readStream.schema("value string").text(str(src))
        kafka_like = raw_lines.select(
            "value",
            F.lit(0).alias("partition"),
            F.lit(0).cast("long").alias("offset"),
            F.current_timestamp().alias("timestamp"),
        )
        flows = netflow_10m(parse_transfers(kafka_like), labels, watermark="10 minutes")

        def sink(batch, _batch_id):
            for r in batch.where(F.col("entity") == "Binance").collect():
                windows[r.ts.timestamp()] = r.value

        query = (
            flows.writeStream.outputMode("update")
            .foreachBatch(sink)
            .option("checkpointLocation", ckpt)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        return query.recentProgress

    (src / "a.json").write_text(_event(1, T0, 10.0) + "\n" + _event(2, T0 + 3_600, 1.0) + "\n")
    run_once()  # watermark tiến tới T0 + 3600 - 600
    at_t0 = {ts: v for ts, v in windows.items() if T0 - 600 < ts <= T0}
    assert at_t0 and set(at_t0.values()) == {10.0}

    # lô sau: một bản trễ (T0 + 60, cũ hơn watermark) + bản trùng của giao dịch 2
    (src / "b.json").write_text(_event(3, T0 + 60, 7.0) + "\n" + _event(2, T0 + 3_600, 1.0) + "\n")
    progress = run_once()
    dropped = sum(
        op.get("numRowsDroppedByWatermark", 0)
        for p in progress
        for op in (p if isinstance(p, dict) else json.loads(p.json)).get("stateOperators", [])
    )
    assert dropped >= 1, "bản trễ bị loại và được đếm (metric stream_late_rows_dropped_total)"
    assert {ts: v for ts, v in windows.items() if T0 - 600 < ts <= T0} == at_t0, (
        "netflow 10 phút không bị sửa bởi bản trễ / bản trùng"
    )
