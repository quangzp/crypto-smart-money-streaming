# Local Run — chạy luồng dữ liệu end-to-end KHÔNG cần K8s

> Môi trường chính từ 2026-10-14 tới phase K8s (plan.md AD4 cập nhật): chốt luồng dữ
> liệu đúng trước, đóng gói lên K8s sau. Stateful services trong docker compose; simulator, batch
> ingest và publish chạy **trên host**; **job Spark** (silver, label registry + gold) chạy trong container
> `spark-job` (image `batch/Dockerfile.spark`: Python 3.12 + Java 17 — cùng image dùng cho K8s), đọc/ghi
> thẳng MinIO qua `s3a://`.
>
> **Thứ tự tích hợp:** luồng dữ liệu (local) → K8s (T4.0a/b) → **observability cuối cùng**
> (Prometheus/Grafana/kafka-exporter/Loki — T4.8). Giai đoạn local kiểm tra bằng CLI,
> log, SQL và Spark UI (§4) — không có Prometheus/Grafana.
>
> **Runbook này mô tả luồng Batching** — đã chạy end-to-end (2026-10-15):
> `/v3/transfers` tới `head − N` → raw zone + bronze → silver → gold → Postgres `final`. **Không
> cần Kafka.** Luồng Real-time (listener `WS /v3/stream` → Kafka → stream → Postgres/`alerts.v1`)
> chưa làm (T3.0s/T3.0d/T3.1) — runbook sẽ thêm §3.x khi đó (`architecture.md` §10.5).
>
> Khôi phục khi tới phase tương ứng:
> - K8s (T4.0a): `git checkout 9dffb0f -- infra/k8s infra/helm scripts/cluster-up.ps1 scripts/cluster-up.sh scripts/cluster-down.ps1 scripts/cluster-down.sh docs/design/infra-ram.md` (`batch/Dockerfile.spark` đã khôi phục 2026-10-15)
> - Dashboard + cấu hình Prometheus/Grafana (T4.8): `git checkout 35ab93e -- infra/grafana infra/prometheus`

## 1. Sơ đồ chạy

```
HOST                                                    DOCKER COMPOSE (profile platform)
simulator.server  :8000 data / :8001 control
        │ HTTP  GET /v3/head · /v3/transfers (khoảng block, cursor)
ingest.batch_ingest_cli ── response gốc ──────────────► minio    localhost:9000  raw/  (s3://lakehouse/lake/batch/raw/transfers_v3/…)
        ├── bronze (delta-rs) ────────────────────────► minio                    bronze/
        └── con trỏ + lease (dải block) ──────────────► postgres localhost:5433 (host) → 5432 (container)
                                                        spark-job (profile jobs, Java 17, run --rm):
                                                          batch.silver.job ◄── bronze (đọc tăng dần, s3a)
                                                            └── silver + quarantine + checkpoint ► minio silver/
                                                          batch.gold.job  ── label registry + gold ► minio gold/
batch.gold.publish       ── gold → kho phục vụ final ─► postgres (alerts, netflow, netflow_by_token)
```

## 2. Chuẩn bị (1 lần)

- Python 3.12, Docker Desktop. **Không cần Java trên host** cho runbook này (Spark chạy trong `spark-job`).
- `pip install -e "./simulator[dev]"` và `pip install -e "./batch[dev]"`.
- Build image job Spark (lại khi đổi dependency): `docker compose -f docker-compose.dev.yml -f batch/compose.batch.yml --profile jobs build spark-job`.
- Chạy test Spark của platform trên host vẫn cần Java 11/17 (`JAVA_HOME`); Windows: `scripts/setup-spark-windows.ps1`
  (winutils + delta jars → `~/.smbatch`).
- `simulator.db` đã có dữ liệu backfill + synthetic (T2.1/T2.2). Synthetic dùng `block_time` cùng thang với
  dữ liệu thật; nguồn đáp án duy nhất: `config/expected_outputs.json` + `config/synthetic_stream.jsonl`
  (sinh lại: `python -m simulator.seeding.cli --db simulator.db --seed 42 --start-block 26181892`).

## 3. Khởi động

```powershell
# 3.1 Stateful services (Kafka chưa cần cho luồng Batching)
# Máy đã có Postgres chiếm cổng 5432 (dịch vụ Windows)? → đổi cổng host:
$env:POSTGRES_PORT = "5433"
docker compose -f docker-compose.dev.yml --profile platform up -d postgres minio minio-init
docker compose -f docker-compose.dev.yml ps        # postgres/minio healthy; minio-init Exited (0), tạo bucket lakehouse (batch ghi dưới lake/batch/)

# 3.2 Bài 1 — mock Data API (1 process, 2 port, chung clock)
python -m simulator.server --db simulator.db
```

Biến môi trường dùng chung cho Bài 2 (mở terminal mới, PowerShell):

```powershell
$env:POSTGRES_DSN = "postgresql://smart_money:smart_money_dev@localhost:5433/smart_money"   # đổi cổng nếu cần
$env:MINIO_ENDPOINT = "http://localhost:9000"      # kèm scheme (delta-rs); mặc định user/pass minioadmin
```

```powershell
# 3.3 Batch ingest (landing) — /v3/transfers tới head − N → raw zone (không lọc, không Kafka)
# --start-block chỉ cần ở lần chạy đầu của một --stream (sau đó con trỏ nằm trong Postgres).
python -m smbatch.ingest.batch_ingest_cli --stream transfers_v3 --start-block 25706193 `
  --api-base-url http://localhost:8000 --raw-uri s3://lakehouse/lake/batch/raw `
  --confirmations 2 --range-blocks 1000          # bỏ --once ⇒ chạy liên tục mỗi --interval giây
```

```powershell
# 3.3b Loader raw → bronze v2 — mỗi dải `done` được nạp một lần (bảng Postgres bronze_loads); giữ mọi bản ghi
python -m smbatch.ingest.bronze_loader_cli --stream transfers_v3 `
  --raw-uri s3://lakehouse/lake/batch/raw --bronze-uri s3://lakehouse/lake/batch/bronze/transfers --once

# 3.3c Bảng giá ngày prices_daily (Binance, có cache) — silver join để tính value_usd; chạy lại khi sửa giá
python -m smbatch.prices.job --prices-uri s3://lakehouse/lake/batch/gold/prices_daily --days 90
```

```powershell
# 3.4 Silver — đọc bronze v2 tăng dần → kiểm tra (rules/quality.py) + gắn giá + dedup (checkpoint trên MinIO), trong container Java 17.
# Lần đầu Spark tải jar Delta + hadoop-aws từ Maven (~300MB) vào volume ivy-cache; các lần sau dùng lại.
# Spark UI: http://localhost:4040 trong lúc job chạy.
docker compose -f docker-compose.dev.yml -f batch/compose.batch.yml --profile jobs run --rm --service-ports spark-job `
  -m smbatch.silver.job --source-uri s3://lakehouse/lake/batch/bronze/transfers `
  --prices-uri s3://lakehouse/lake/batch/gold/prices_daily --silver-uri s3://lakehouse/lake/batch/silver/transfers --checkpoint-uri s3://lakehouse/lake/batch/silver/checkpoints/silver `
  --quarantine-uri s3://lakehouse/lake/batch/silver/quarantine --available-now
```

```powershell
# 3.5 Gold batch — làm mới label registry (seed + config/manual_labels.yaml + deposit address suy ra,
#     SCD2 tại s3://lakehouse/lake/batch/gold/label_registry) rồi silver → gold (MERGE idempotent; chạy lại bao nhiêu lần cũng được)
docker compose -f docker-compose.dev.yml -f batch/compose.batch.yml --profile jobs run --rm spark-job `
  -m smbatch.gold.job --silver-uri s3://lakehouse/lake/batch/silver/transfers --gold-uri s3://lakehouse/lake/batch/gold `
  --registry config/seed_addresses.yaml --config config/gold.yaml

# 3.6 Publish — gold final/retracted → Postgres (provisional không ghi đè được final/retracted); delta-rs, không cần JVM, chạy trên host
python -m smbatch.gold.publish --gold-uri s3://lakehouse/lake/batch/gold

# 3.7 Đối soát (T3.3c) — provisional mồ côi → retracted, reliability % + recall → bảng reconcile_runs; delta-rs, trên host
python -m smbatch.gold.reconcile --silver-uri s3://lakehouse/lake/batch/silver/transfers --config config/gold.yaml

# 3.8 Chốt Lambda (D1, tasks/fault-tolerance-plan.md) — gold final/retracted + provisional mồ côi → Cassandra alerts_final,
#     rồi tiến finalization_watermark (dấu commit, ghi sau cùng); dashboard gộp alerts + alerts_final, ưu tiên bản chốt.
#     Cần Cassandra (profile streaming) + schema mới (cassandra-init chạy schema.cql, CREATE IF NOT EXISTS).
#     Windows + Python 3.12: cassandra-driver cần thêm `pip install pyasyncore` (Linux dùng libev, không cần).
$env:CASSANDRA_HOSTS = "localhost"
python -m smbatch.gold.finalize --gold-uri s3://lakehouse/lake/batch/gold --silver-uri s3://lakehouse/lake/batch/silver/transfers

# 3.9 Kiểm bất biến dữ liệu (GĐ1) — I1–I5; mã thoát 1 nếu có FAIL; I4/I5 đọc Cassandra (--serving postgres cho kho cũ)
python -m smbatch.verify check --bronze-uri s3://lakehouse/lake/batch/bronze/transfers `
  --silver-uri s3://lakehouse/lake/batch/silver/transfers --quarantine-uri s3://lakehouse/lake/batch/silver/quarantine `
  --gold-uri s3://lakehouse/lake/batch/gold --report reports/checks.json

# 3.10 Đối chiếu luật alert Real-time ↔ Batching (D2, Batching là chuẩn) — FAIL nếu có lệch chưa giải thích
python -m smbatch.verify parity --realtime-lake s3a://lakehouse/lake `
  --silver-uri s3://lakehouse/lake/batch/silver/transfers --gold-uri s3://lakehouse/lake/batch/gold `
  --report reports/parity.json
```

### 3.11. Cả chu kỳ batch một lệnh (GĐ3 — cùng thứ tự với DAG `smart_money_batch`)

Thay cho chạy tay §3.2–3.9: `smbatch.pipeline` chạy prices → ingest → bronze → silver → gate → gold →
publish → finalize → verify, **dừng ở bước lỗi đầu tiên**. Mọi bước idempotent nên sửa xong chạy
tiếp bằng `--from <bước>`. Đường dẫn lake lấy từ env của container `spark-job`
(`batch/compose.batch.yml`, đổi trong `.env`). Lần đầu một `--stream`: đặt `BATCH_START_BLOCK`.

```bash
scripts/local-batch.sh                     # trong container spark-job (cần Cassandra cho finalize/verify)
scripts/local-batch.sh --from gold --retries 2
HOST=1 scripts/local-batch.sh --to silver  # chạy bằng Python trên máy
python -m smbatch.pipeline list            # xem các bước
```

| Mã thoát | Nghĩa | Làm gì |
|---|---|---|
| 3 | Cổng chất lượng chặn (quarantine vượt ngưỡng `config/gold.yaml` › `quality`) | Xem `python -m smbatch.verify gate`. Sửa nguồn/giá rồi dựng lại silver, hoặc chấp nhận có ghi chú: `python -m smbatch.verify gate --accept-quarantine --note "lý do"` |
| 75 | Bảng Delta đang có writer khác (advisory lock Postgres) | Đợi job kia xong rồi chạy lại. Chạy một mình không có Postgres: `LAKE_WRITER_LOCK=0` |
| khác | Lỗi tạm (mạng, R2, Cassandra) | `--retries N` hoặc chạy lại `--from <bước>` |

Lake trên R2: retry/timeout object store qua `LAKE_TIMEOUT`, `LAKE_MAX_RETRIES`, `LAKE_RETRY_TIMEOUT`
(delta-rs) và `S3A_RETRY_LIMIT`, `S3A_ATTEMPTS`… (Spark). `LAKE_CONDITIONAL_PUT=etag` bật commit
Delta bằng conditional PUT cho delta-rs (chưa thử trên R2 thật).

Điều khiển clock (load test / demo): `POST http://localhost:8001/control/speed {"speed": 100}`, `/control/loop`, `/control/seek`, `GET /control/status`.
Để ingest một **cửa sổ** cố định: đặt speed rất nhỏ, `seek` tới block cuối cửa sổ (loop tắt ⇒ head bị chặn tại đó), rồi chạy §3.3 với `--start-block` = đầu cửa sổ.

## 4. Kiểm tra luồng dữ liệu (checklist — không cần Prometheus/Grafana)

| Chặng | Kiểm tra | Kỳ vọng |
|---|---|---|
| Data API | `GET http://localhost:8000/v3/head` | `head_block` tăng theo speed (loop bật ⇒ vượt `max_block`, `replay_epoch` tăng) |
| Batch ingest | log `lượt xong: {...} \| chốt tới N` · tùy chọn `INGEST_METRICS_PORT` + `curl /metrics` | `chốt tới` = `head − N`; `sm_ingest_backlog_blocks` về 0; `sm_ingest_transfers_fetched_total` |
| Con trỏ | `select status, count(*), max(to_block) from ingest_ranges where stream='transfers_v3' group by 1` | mọi dải `done`, `max(to_block)` = `head − N`; `attempts > 1` = dải làm lại |
| Raw zone | MinIO console http://localhost:9001 → `raw/transfers_v3/{from}-{to}/page-NNNNN.json.gz` | 1 file/trang; fetch lại ghi đè cùng đường dẫn |
| Loader → bronze | log `[bronze-loader] {'ranges': …, 'pages': …, 'rows': …}` · bảng `bronze_loads` | số dòng bronze = số transfer API trả về (kể cả bản hỏng); chạy lại → `rows: 0` |
| Bronze | MinIO console → `bronze/transfers` | có `_delta_log` + partition `date=` (`unknown` nếu thiếu `block_time`); có thể có row trùng khi nạp lại |
| Giá | log `[prices-daily] rows=… dates=… written=0/1` | `written = 0` khi chạy lại không đổi |
| Silver | log `[silver-sink] batch_id=… rows=… quarantined=…` · snippet §4.1 | số row = số `dedup_key` duy nhất của bronze trừ bản hỏng/thiếu giá; quarantine = các bản hỏng kèm lý do (`select reason, count(*)`) |
| Label registry | log `[label-registry] {'registry_current': …, 'registry_deposit': …, 'registry_written': 0/1}` | `registry_written = 0` khi chạy lại không đổi gì; synthetic ③: ví trung gian thành `Binance deposit` |
| Gold | log `[gold-batch] alerts=… netflow=… netflow_by_token=… {suppressed…}` | synthetic: ① `alerts` CRITICAL (Jump → Binance, $5M) · ② `suppressed_same_entity=1` · ③ CRITICAL (Jump → Binance deposit) · ④ HIGH + `netflow` ±1.5M/−1.2M |
| Kho phục vụ | `select signal_state, count(*) from alerts group by 1` (cũng `netflow`) | `final` (+ `retracted` khi đối soát rút lại); publish lại không đổi dòng nào (`updated_at` giữ nguyên) |
| Đối soát | log `[reconcile] {...}` · `select * from reconcile_runs order by run_id desc limit 1` | chạy lại: `retracted_alerts = 0`; chưa có luồng Real-time ⇒ `reliability_pct`/`recall_pct` null |
| Chốt Lambda | log `[finalize] {...}` · `cqlsh -e "select * from smart_money.finalization_watermark"` | `through_ts` = `block_time` lớn nhất silver; có luồng Real-time ⇒ `reliability_pct`/`recall_pct` có số; `/api/v1/alerts` có `signal_state` + `finalized_through` |
| Bất biến | `python -m smbatch.verify check` | mọi check PASS (hoặc PENDING khi loader chưa chạy tới) |
| Cổng chất lượng | `python -m smbatch.verify gate` | `PASS` hoặc `ACCEPTED` (mã 0); `BLOCKED` ⇒ gold không chạy |
| Đối chiếu luật | `python -m smbatch.verify parity` | PASS; mọi lệch đều có nguyên nhân (không có `unexplained`) |

### 4.1. Đọc Delta trên MinIO bằng delta-rs (không cần Spark)

```python
from deltalake import DeltaTable
opts = {"AWS_ENDPOINT_URL": "http://localhost:9000", "AWS_ACCESS_KEY_ID": "minioadmin",
        "AWS_SECRET_ACCESS_KEY": "minioadmin", "AWS_ALLOW_HTTP": "true", "AWS_REGION": "us-east-1"}
for uri in ["s3://lakehouse/lake/batch/bronze/transfers", "s3://lakehouse/lake/batch/silver/transfers", "s3://lakehouse/lake/batch/gold/alerts", "s3://lakehouse/lake/batch/gold/netflow"]:
    df = DeltaTable(uri, storage_options=opts).to_pandas()
    print(uri, len(df))
```

## 5. Dọn dẹp

```powershell
docker compose -f docker-compose.dev.yml --profile platform down      # giữ volume
docker compose -f docker-compose.dev.yml --profile platform down -v   # xóa sạch MinIO/Postgres
```

Reset luồng Batching: dựng lại **silver** từ bronze = xóa `s3://lakehouse/lake/batch/silver/transfers` + checkpoint `s3://lakehouse/lake/batch/silver/checkpoints/silver` rồi chạy lại §3.4
(kết quả identical — bronze là nguồn sự thật). Chạy lại ingest từ đầu một luồng: dùng `--stream` mới (con trỏ và `start_block` của
một luồng bất biến sau lần chạy đầu), hoặc `delete from ingest_ranges where stream = '…'`.

## 6. Khác biệt so với chạy trên K8s (để nhớ khi vào phase K8s)

| Chủ đề | Local (hiện tại) | K8s (Phase 4) |
|---|---|---|
| Job Spark | `docker compose run spark-job` (image `smbatch:0.1.0-spark`, `local[2]`) | cùng image qua `SparkApplication` / CronJob (T4.0b) |
| Postgres | `localhost:5433` (cổng host đổi qua `POSTGRES_PORT`) | `postgres:5432` (Service DNS) |
| MinIO endpoint | `http://localhost:9000` | `http://minio:9000` |
| MinIO image | `bitnamilegacy/minio` (upstream `minio/minio` đã gỡ) — `versions.md` §7 | cùng catalog `bitnamilegacy` (chart Bitnami) |
| Data API | `http://localhost:8000` | `http://host.docker.internal:8000` (ingestion.md D1) |
| Secrets | env thường (dev) | K8s Secret (T3.6) |
| Quan sát | log + SQL + Spark UI + `curl /metrics` | kube-prometheus-stack + Grafana + Loki — **tích hợp cuối cùng (T4.8)** |
| Scaling | 1 worker (`PostgresRangeStore` sẵn nhiều worker song song) | HPA/KEDA batch ingest worker theo `sm_ingest_backlog_blocks` + dynamic allocation (AD7) |

## 7. Cấu hình qua `.env` — lake trên Cloudflare R2 thay cho MinIO

Mọi CLI của `smbatch` (ingest, loader, prices, publish, reconcile, job Spark) tự nạp `.env` ở gốc repo
(`smbatch/envfile.py`; tìm từ thư mục hiện tại đi ngược lên). Biến đã đặt trong shell **được ưu tiên** hơn
`.env`. `SMBATCH_ENV_FILE=<đường dẫn>` để dùng file khác, đặt rỗng để tắt. Container `spark-job` nhận
biến qua `batch/compose.batch.yml` (compose tự đọc `.env` ở gốc repo để thay `${...}`).

`.env` dạng `KEY=value` (không dùng `$env:` — cùng file với `scripts/local-streaming.sh`), đã gitignore:

```dotenv
# Lake trên R2 — R2 dashboard → R2 Object Storage → Manage API tokens (quyền Object Read & Write)
MINIO_ENDPOINT=https://<ACCOUNT_ID>.r2.cloudflarestorage.com
MINIO_ROOT_USER=<Access Key ID>
MINIO_ROOT_PASSWORD=<Secret Access Key>
MINIO_ALLOW_HTTP=false
AWS_REGION=auto

# Postgres vẫn chạy trong compose (đổi cổng nếu 5432 bận)
POSTGRES_DSN=postgresql://smart_money:smart_money_dev@localhost:5433/smart_money
```

- Host và container `spark-job` dùng chung `MINIO_ENDPOINT`. Endpoint `localhost`/`127.0.0.1` (MinIO local
  nhìn từ host) được job trong container tự đổi thành `minio:9000` (`MINIO_LOCALHOST_ALIAS`).
- Tạo bucket tên **`lakehouse`** trên R2 (mọi URI trong runbook là `s3://lakehouse/lake/batch/...`); khi đó
  không cần `minio`/`minio-init`, chỉ bật `postgres` ở §3.1.
- Quay lại MinIO local: bỏ các dòng `MINIO_*`/`AWS_REGION` khỏi `.env` (mặc định là MinIO trong compose),
  đặt `MINIO_ENDPOINT=http://localhost:9000` trong shell như §3.
- Biến đọc lúc import (`API_BASE_URL`, `RAW_ZONE_DIR`, `BINANCE_API_BASE`, `PRICE_CACHE_PATH` làm giá trị
  mặc định) không lấy từ `.env` — đặt trong shell hoặc truyền cờ CLI.
- Test (`batch/tests/conftest.py`) tắt việc nạp `.env`, nên `pytest` không bao giờ chạm R2 thật.
