# Streaming Design — Spark Structured Streaming → silver (T2.3)

> Phạm vi T2.3: skeleton — Kafka `transfers.v1` → parse Transfer v1 → silver
> Delta, checkpoint MinIO-ready, kill -9 recovery. Nghiệp vụ alert/netflow dựng
> trên nền này ở T3.1/T3.2. Kiến trúc tổng: `architecture.md` §3.
>
> **Cập nhật 2026-10-14:** job này trở thành bước **làm sạch** của luồng Batching.
> Ở T3.0b nguồn đổi từ Kafka sang **bronze Delta** (đọc tăng dần) → silver suy ra từ
> bronze (medallion thật, dựng lại được không cần Kafka). Dedup MERGE, quarantine,
> checkpoint giữ nguyên. Tài liệu bên dưới mô tả bản T2.3 (nguồn Kafka) đang chạy.

## 1. Dataflow

```
Kafka transfers.v1 (key=address, 12 partitions)          SyntheticSource (test/dev)
        │                                                        │
        └────────────► build_source() → DataFrame[payload] ◄─────┘
                                │  (payload = JSON string)
                        parse_json(): from_json PERMISSIVE
                          + _corrupt_record + giữ raw_payload
                                │
                        classify(): 15 rule DQ → reason
                          ├─ valid   → silver (dedup_key, date partition)
                          └─ invalid → quarantine (payload + reason)
                                │
                    foreachBatch → write_batch() (AD2)
                      silver:     MERGE ON dedup_key  WHEN NOT MATCHED INSERT
                      quarantine: MERGE ON sha2(payload)
                      + checkpointLocation (exactly-once = checkpoint + idempotent sink)
```

- **Nguồn:** `delta` — **bronze v2** đọc tăng dần (AD9: silver suy ra từ bronze, không đọc Kafka) hoặc
  `synthetic` — file-stream đọc thư mục JSON, 1 record/file, `maxFilesPerTrigger=1` (dùng cho test kill -9).
  Cả hai trả cột `payload` = JSON **bản ghi gốc Data API v3** (10 field) — bronze v2 giữ nguyên chuỗi này nên
  không phải dựng lại; Kafka `transfers.v1` của luồng Real-time cũng mang đúng dạng này. Dựng lại silver = xóa
  checkpoint + silver rồi chạy lại trên bronze (test `test_silver_from_bronze.py`: kết quả identical).
- **Kiểm tra + giá ở silver (T3.0g)** — `rules/quality.py` (`parse_raw` + `classify`), **một bộ luật duy nhất** dùng
  chung với job stream Real-time: 13 luật cấu trúc theo thứ tự ưu tiên (JSON/schema, thiếu field, `unexpected_field`,
  token whitelist, pattern hash/địa chỉ, `amount_raw` số, `decimals` 0..18, `amount > 0`, `token_address` khớp ETH)
  rồi join bảng giá `prices_daily` (đọc một lần khi job khởi động) → `value_usd`. Không có giá ⇒ quarantine
  `missing_price` (không còn `value_usd = 0`). Silver tự vệ trước record hỏng, không crash query.
- **`unexpected_field`:** `from_json` bỏ qua field thừa → kiểm bằng số key top-level = 10 của bản ghi gốc.
- **Priority reason:** rule đầu danh sách thắng (`_reject_reason` dựng case
  ngược danh sách).

## 2. Exactly-once (AD2 — trình bày đúng: *effectively-once*)

1. **Checkpoint** (`checkpointLocation`): offset nguồn + trạng thái batch.
   Crash giữa chừng → batch chưa commit bị **replay** từ checkpoint.
2. **Idempotent sink:** mỗi batch ghi bằng Delta **MERGE theo khóa tự nhiên** —
   replay cùng batch không sinh row mới:
   - silver: `dedup_key = tx_hash:log_index` (đồng bộ contract `Transfer.dedup_key`);
   - quarantine: `quarantine_key = sha2(payload)` — payload gốc là hàm xác định
     nên key ổn định qua replay.
3. **Trong batch:** `dropDuplicates(dedup_key)` bắt buộc trước MERGE (Delta
   MERGE từ chối nhiều source row cùng khóa; payload trùng thì giống hệt nhau).
4. Hệ quả: bronze at-least-once của batch ingest (dải làm lại ⇒ có thể trùng) + dedup silver = exactly-once
   hiệu dụng trên silver. Chứng minh: `test_silver_recovery.py` (kill -9) +
   `test_silver_sink.py::test_write_batch_replay_is_idempotent` (replay ×3).

## 3. Version pins (chốt tại T2.3 — cập nhật `versions.md` §4)

| Thành phần | Pin | Ghi chú |
|---|---|---|
| pyspark | 3.5.x (`>=3.5.1,<3.6`), dev build 3.5.9 | Java 8/11/17 — dev máy này chạy Java 11 |
| delta-spark | 3.2.x (3.2.1) | `io.delta.sql.DeltaSparkSessionExtension` + catalog **`org.apache.spark.sql.delta.catalog.DeltaCatalog`** (Delta 3.x đổi tên class, không còn `io.delta.sql.DeltaSparkSessionCatalog`) |
| Protocol | Tương thích 2 chiều với delta-rs 1.6.6 | test: silver (Spark-ghi) đọc bằng delta-rs; bronze (delta-rs-ghi) đọc bằng Spark |
| hadoop-aws | sẽ thêm khi chạy checkpoint `s3a://` thật (CP1) | jar chưa bundle ở dev |

## 4. Checkpoint & storage

- Dev/test: local FS (`data/checkpoints/stream-silver`, `data/silver/transfers`).
- MinIO: đặt `MINIO_ENDPOINT` (+`MINIO_ROOT_USER/PASSWORD`, `MINIO_ALLOW_HTTP`)
  → job tự gắn `fs.s3a.*`; URI `s3://` chuẩn hóa thành `s3a://` cho Spark.
- Bảng Delta tạo lần đầu bằng append; từ batch sau chuyển MERGE. Partition
  silver theo `date` (block_time UTC; session timezone ép UTC cho determinism).

## 5. Cấu hình (CLI = env, 12-factor)

| CLI | Env | Mặc định |
|---|---|---|
| `--source-format` | `STREAM_SOURCE_FORMAT` | `kafka` |
| `--source-uri` | `STREAM_SOURCE_URI` / `KAFKA_BOOTSTRAP` | — |
| `--topic` | `STREAM_TOPIC` | `transfers.v1` |
| `--silver-uri` | `SILVER_URI` | `data/silver/transfers` |
| `--checkpoint-uri` | `STREAM_CHECKPOINT_URI` | `data/checkpoints/stream-silver` |
| `--quarantine-uri` | `STREAM_QUARANTINE_URI` | `data/silver/quarantine` |
| `--max-offsets-per-trigger` | `MAX_OFFSETS_PER_TRIGGER` | không giới hạn |
| `--trigger-interval` | `STREAM_TRIGGER_INTERVAL` | as-fast-as-possible |
| `--available-now` | `STREAM_AVAILABLE_NOW` | false (chạy liên tục) |

Spark session: `SPARK_MASTER` (mặc định `local[*]`), `SPARK_DELTA_JARS` (đường
dẫn jar local, không cần mạng), `SPARK_EXTRA_PACKAGES` (CI/cluster), `SPARK_UI_ENABLED`,
`SPARK_LOG_LEVEL`, `SPARK_SHUFFLE_PARTITIONS` (mặc định 8 ở skeleton).

Chạy:

```bash
python -m smplatform.batch.silver.job --source-format kafka \
  --source-uri "$KAFKA_BOOTSTRAP" --silver-uri s3://bronze/silver \
  --checkpoint-uri s3://bronze/checkpoints/stream-silver
```

## 6. Kill -9 recovery — AC và cách đo

`platform/tests/test_silver_recovery.py` (marker `spark_slow`, ~2–4 phút):

1. Seed SyntheticSource 7 file = 4 event unique + 2 nhân bản + 1 record hỏng.
2. Job chạy liên tục (`--trigger-interval 4s`, `maxFilesPerTrigger=1`); poll
   silver qua **delta-rs**, thấy batch đầu → `taskkill /F /T` (Windows) /
   `killpg SIGKILL` (Linux) — kill cứng cả tree python+JVM.
3. Assert lần 1 dừng giữa chừng (số key < 4).
4. Restart cùng checkpoint `--available-now` → chạy cạn nguồn, rc=0.
5. Assert: silver đúng 4 row / đúng bộ dedup_key (không mất, không trùng);
   quarantine có đúng record hỏng kèm `reason=bad_tx_hash`; đọc bằng delta-rs.

Kết quả verified: 2026-10-13, chạy được liên tục (không flake qua 2 lần run
toàn suite). Trên CI (ubuntu + temurin 17) jars Delta resolve qua Maven bằng
`configure_spark_with_delta_pip`; trên Windows dev dùng `SPARK_DELTA_JARS`.

## 7. Not-yet (nằm ở task sau)

- `SparkApplication` spark-operator + dynamic allocation + decommission (T3.5).
- Metrics từng stage cho Prometheus (T2.5 — hiện chỉ log `[silver-sink]` stdout).
- GE trên silver/gold + late-arriving policy (T2.4 / T3.4).
- Merger bronze→silver rebuild từ time travel (batch, T3.3).
