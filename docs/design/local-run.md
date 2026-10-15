# Local Run — chạy luồng dữ liệu end-to-end KHÔNG cần K8s

> Môi trường chính từ 2026-10-14 tới phase K8s (plan.md AD4 cập nhật): chốt luồng dữ
> liệu đúng trước, đóng gói lên K8s sau. Stateful services trong docker compose;
> mọi ứng dụng (simulator, poller, stream, batch) chạy **trên host**.
>
> **Thứ tự tích hợp:** luồng dữ liệu (local) → K8s (T4.0a/b) → **observability cuối cùng**
> (Prometheus/Grafana/kafka-exporter/Loki — T4.8). Giai đoạn local kiểm tra bằng CLI,
> log và Spark UI (§4) — không có Prometheus/Grafana.
>
> **Runbook này mô tả code hiện tại** (poller REST v1 làm cả hai việc: ghi bronze + Kafka). Sau
> T3.0b/T3.0d bước 3.3 tách thành **listener real-time** (`WS /v3/stream` → Kafka, không raw) và
> **batch ingest** (`/v3/transfers` tới `head − N` → raw zone `s3://raw/` + bronze, không Kafka); bước
> 3.4 đổi nguồn sang bronze — cập nhật runbook cùng PR của hai task đó (`architecture.md` §10.5).
>
> Khôi phục khi tới phase tương ứng:
> - K8s (T4.0a): `git checkout 9dffb0f -- infra/k8s infra/helm scripts/cluster-up.ps1 scripts/cluster-up.sh scripts/cluster-down.ps1 scripts/cluster-down.sh docs/design/infra-ram.md`
> - Dashboard + cấu hình Prometheus/Grafana (T4.8): `git checkout 35ab93e -- infra/grafana infra/prometheus`

## 1. Sơ đồ chạy

```
HOST                                                    DOCKER COMPOSE (profile platform)
simulator.server.run  :8000 data / :8001 control
        │ HTTP
poller_cli ───────────────────────────────────────────► kafka    localhost:9092 (EXTERNAL)
        └── bronze (delta-rs) ────────────────────────► minio    localhost:9000 (bronze/silver/gold), console :9001
batch.silver.job (Spark, UI :4040) ◄── transfers.v1 ── kafka  postgres localhost:5432
        └── silver/quarantine + checkpoint ───────────► minio
batch.gold.job (Spark) ── silver → gold ──────────────► minio
```

## 2. Chuẩn bị (1 lần)

- Python 3.12, Java 11 hoặc 17 (`JAVA_HOME`), Docker Desktop.
- `pip install -e "./simulator[dev]"` và `pip install -e "./platform[dev]"`.
- Windows: `scripts/setup-spark-windows.ps1` (winutils + delta jars → `~/.smplatform`).
- `simulator.db` đã có dữ liệu backfill + synthetic (T2.1/T2.2).

## 3. Khởi động

```powershell
# 3.1 Stateful services
docker compose -f docker-compose.dev.yml --profile platform up -d
docker compose -f docker-compose.dev.yml ps        # kafka/minio/postgres healthy; kafka-init + minio-init Exited (0)

# 3.2 Bài 1 — mock Data API (1 process, 2 port, chung clock)
python -m simulator.server.run --db simulator.db
```

Biến môi trường dùng chung cho Bài 2 (mở terminal mới, PowerShell):

```powershell
$env:KAFKA_BOOTSTRAP = "localhost:9092"
$env:MINIO_ENDPOINT = "http://localhost:9000"
$env:MINIO_ROOT_USER = "minioadmin"
$env:MINIO_ROOT_PASSWORD = "minioadmin"
```

```powershell
# 3.3 Poller (Bài 2) — Data API → gate → bronze + Kafka
$env:API_BASE_URL = "http://localhost:8000"
$env:BRONZE_URI = "s3://bronze/transfers"
$env:POLLER_METRICS_PORT = "9100"   # tùy chọn: endpoint /metrics để xem số đếm bằng curl (không cần Prometheus)
python -m smplatform.ingest.poller_cli --addresses config/seed_addresses.yaml --interval 2
```

```powershell
# 3.4 Stream — Kafka → silver (checkpoint trên MinIO)
# SPARK_EXTRA_PACKAGES (connector Kafka + hadoop-aws) resolve qua Maven — cần mạng lần đầu,
# sau đó cache trong ~/.ivy2. Áp dụng cả khi đặt SPARK_DELTA_JARS (đã sửa 2026-10-14).
$env:SPARK_EXTRA_PACKAGES = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4"
$env:SPARK_MASTER = "local[2]"
$env:SPARK_UI_ENABLED = "true"      # Spark UI http://localhost:4040 — tab Structured Streaming
python -m smplatform.batch.silver.job --source-format kafka --source-uri localhost:9092 `
  --silver-uri s3://silver/transfers --checkpoint-uri s3://silver/checkpoints/stream-silver `
  --quarantine-uri s3://silver/quarantine --trigger-interval "15 seconds" --max-offsets-per-trigger 5000
```

```powershell
# 3.5 Gold batch — silver → gold (MERGE idempotent; chạy lại bao nhiêu lần cũng được)
$env:SPARK_EXTRA_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4"
python -m smplatform.batch.gold.job --silver-uri s3://silver/transfers --gold-uri s3://gold `
  --registry config/seed_addresses.yaml --config config/gold.yaml
```

Điều khiển clock (load test / demo): `POST http://localhost:8001/control/speed {"speed": 100}`, `/control/loop`, `/control/seek`, `GET /control/status`.

## 4. Kiểm tra luồng dữ liệu (checklist — không cần Prometheus/Grafana)

| Chặng | Kiểm tra | Kỳ vọng |
|---|---|---|
| Data API | `GET http://localhost:8000/v1/head` | `head_block` tăng theo speed |
| Poller | log `pass done in …s: {...}` · tùy chọn `curl http://localhost:9100/metrics` | `produced` tăng; `sm_poller_head_block` vs `sm_poller_watermark_block` bám sát; `sm_poller_gate_rejected_total{reason}` |
| Kafka | `docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic transfers.v1` | offset tăng trên 12 partition |
| Stream | log `[silver-sink] batch_id=… rows=… quarantined=…` · Spark UI http://localhost:4040 → Structured Streaming | input rate ≈ processing rate; batch duration < trigger interval |
| Bronze | MinIO console http://localhost:9001 → `bronze/transfers` | có `_delta_log` + partition `date=` |
| Silver | snippet §4.1 | số row = số `dedup_key` duy nhất; quarantine có `reason` |
| Gold | snippet §4.1 | `alerts` có synthetic ① (Jump → Binance 14, $5M, CRITICAL); `netflow` có cửa sổ ④ ±1.5M/−1.2M |
| Stream đã bắt kịp? | so offset cuối Kafka (dòng Kafka) với offset trong Spark UI / log batch gần nhất | các batch gần nhất `rows=0` khi poller đã dừng hoặc theo kịp head |

Lưu ý: Spark Structured Streaming **không commit offset vào Kafka consumer group** (offset nằm trong checkpoint), nên `kafka-consumer-groups.sh` không cho thấy lag của job Spark — dùng Spark UI/log như bảng trên.

### 4.1. Đọc Delta trên MinIO bằng delta-rs (không cần Spark)

```python
from deltalake import DeltaTable
opts = {"AWS_ENDPOINT_URL": "http://localhost:9000", "AWS_ACCESS_KEY_ID": "minioadmin",
        "AWS_SECRET_ACCESS_KEY": "minioadmin", "AWS_ALLOW_HTTP": "true", "AWS_REGION": "us-east-1"}
for uri in ["s3://bronze/transfers", "s3://silver/transfers", "s3://gold/alerts", "s3://gold/netflow"]:
    df = DeltaTable(uri, storage_options=opts).to_pandas()
    print(uri, len(df))
```

## 5. Dọn dẹp

```powershell
docker compose -f docker-compose.dev.yml --profile platform down      # giữ volume
docker compose -f docker-compose.dev.yml --profile platform down -v   # xóa sạch MinIO/Postgres
```

Reset poller/stream: xóa `data/poller_state.db` (hoặc `--reset-state`) và checkpoint `s3://silver/checkpoints/stream-silver` — chỉ làm khi muốn replay từ đầu (silver MERGE nên replay không sinh trùng).

## 6. Khác biệt so với chạy trên K8s (để nhớ khi vào phase K8s)

| Chủ đề | Local (hiện tại) | K8s (Phase 4) |
|---|---|---|
| Kafka bootstrap | `localhost:9092` | `kafka:9092` (Service DNS) |
| MinIO endpoint | `http://localhost:9000` | `http://minio:9000` |
| Data API | `http://localhost:8000` | `http://host.docker.internal:8000` (ingestion.md D1) |
| Secrets | env thường (dev) | K8s Secret (T3.6) |
| Quan sát | log + Spark UI + `curl /metrics` | kube-prometheus-stack + Grafana + Loki — **tích hợp cuối cùng (T4.8)** |
| Scaling | không | HPA/KEDA batch ingest worker (backlog block) + dynamic allocation (AD7) |
