# Local Run — chạy luồng dữ liệu end-to-end KHÔNG cần K8s

> Môi trường chính từ 2026-10-14 tới phase K8s (plan.md AD4 cập nhật): chốt luồng dữ
> liệu đúng trước, đóng gói lên K8s sau cùng. Stateful services trong docker compose;
> mọi ứng dụng (simulator, poller, stream, batch) chạy **trên host**.
> Manifest K8s/Helm cũ (CP1) nằm ở commit `9dffb0f` — khôi phục khi vào phase K8s:
> `git checkout 9dffb0f -- infra/k8s infra/helm scripts/cluster-up.ps1 scripts/cluster-up.sh scripts/cluster-down.ps1 scripts/cluster-down.sh docs/design/infra-ram.md`

## 1. Sơ đồ chạy

```
HOST                                                    DOCKER COMPOSE
simulator.server.run  :8000 data / :8001 control
        │ HTTP
poller_cli (:9100 metrics) ───────────────────────────► kafka  localhost:9092 (EXTERNAL)
        └── bronze (delta-rs) ────────────────────────► minio  localhost:9000 (bronze/silver/gold)
stream.job (Spark) ◄── transfers.v1 ── kafka            postgres localhost:5432
        └── silver/quarantine + checkpoint ───────────► minio
gold.batch (Spark) ── silver → gold ──────────────────► minio
                                                        prometheus :9090 ─ scrape host:9100 + kafka-exporter
                                                        grafana    :3300 (admin/admin, dashboard sm-cp1)
```

## 2. Chuẩn bị (1 lần)

- Python 3.12, Java 11 hoặc 17 (`JAVA_HOME`), Docker Desktop.
- `pip install -e "./simulator[dev]"` và `pip install -e "./platform[dev]"`.
- Windows: `scripts/setup-spark-windows.ps1` (winutils + delta jars → `~/.smplatform`).
- `simulator.db` đã có dữ liệu backfill + synthetic (T2.1/T2.2).

## 3. Khởi động

```powershell
# 3.1 Stateful services (+ observability)
docker compose -f docker-compose.dev.yml --profile platform --profile observability up -d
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
$env:POLLER_METRICS_PORT = "9100"
python -m smplatform.ingest.poller_cli --addresses config/seed_addresses.yaml --interval 2
```

```powershell
# 3.4 Stream — Kafka → silver (checkpoint trên MinIO)
# LƯU Ý: khi SPARK_DELTA_JARS được đặt, job.py BỎ QUA SPARK_EXTRA_PACKAGES → thiếu
# connector Kafka + hadoop-aws. Với job đọc Kafka/MinIO: xóa SPARK_DELTA_JARS (resolve
# jars qua Maven, cần mạng lần đầu) hoặc chép 2 jar đó vào thư mục SPARK_DELTA_JARS.
Remove-Item Env:SPARK_DELTA_JARS -ErrorAction SilentlyContinue
$env:SPARK_EXTRA_PACKAGES = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4"
$env:SPARK_MASTER = "local[2]"
python -m smplatform.stream.job --source-format kafka --source-uri localhost:9092 `
  --silver-uri s3://silver/transfers --checkpoint-uri s3://silver/checkpoints/stream-silver `
  --quarantine-uri s3://silver/quarantine --trigger-interval "15 seconds" --max-offsets-per-trigger 5000
```

```powershell
# 3.5 Gold batch — silver → gold (MERGE idempotent; chạy lại bao nhiêu lần cũng được)
$env:SPARK_EXTRA_PACKAGES = "org.apache.hadoop:hadoop-aws:3.3.4"
python -m smplatform.gold.batch --silver-uri s3://silver/transfers --gold-uri s3://gold `
  --registry config/seed_addresses.yaml --config config/gold.yaml
```

Điều khiển clock (load test / demo): `POST http://localhost:8001/control/speed {"speed": 100}`, `/control/loop`, `/control/seek`, `GET /control/status`.

## 4. Kiểm tra luồng dữ liệu (checklist)

| Chặng | Kiểm tra | Kỳ vọng |
|---|---|---|
| Data API | `GET http://localhost:8000/v1/head` | `head_block` tăng theo speed |
| Poller | Grafana `sm-cp1` (http://localhost:3300) · `http://localhost:9100/metrics` | produced/s > 0, head vs watermark bám sát, DLQ theo lý do |
| Kafka | `docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic transfers.v1` | offset tăng trên 12 partition |
| Bronze | MinIO console http://localhost:9001 → `bronze/transfers` | có `_delta_log` + partition `date=` |
| Silver | snippet §4.1 | số row = số `dedup_key` duy nhất; quarantine có `reason` |
| Gold | snippet §4.1 | `alerts` có synthetic ① (Jump → Binance 14, $5M, CRITICAL); `netflow` có cửa sổ ④ ±1.5M/−1.2M |
| Consumer lag | Grafana panel "Consumer lag" | về ~0 sau khi poller bắt kịp |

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
docker compose -f docker-compose.dev.yml --profile platform --profile observability down      # giữ volume
docker compose -f docker-compose.dev.yml --profile platform --profile observability down -v   # xóa sạch MinIO/Postgres
```

Reset poller/stream: xóa `data/poller_state.db` (hoặc `--reset-state`) và checkpoint `s3://silver/checkpoints/stream-silver` — chỉ làm khi muốn replay từ đầu (silver MERGE nên replay không sinh trùng).

## 6. Khác biệt so với chạy trên K8s (để nhớ khi vào phase K8s)

| Chủ đề | Local (hiện tại) | K8s (phase cuối) |
|---|---|---|
| Kafka bootstrap | `localhost:9092` | `kafka:9092` (Service DNS) |
| MinIO endpoint | `http://localhost:9000` | `http://minio:9000` |
| Data API | `http://localhost:8000` | `http://host.docker.internal:8000` (ingestion.md D1) |
| Secrets | env thường (dev) | K8s Secret (T3.6) |
| Metrics | Prometheus scrape `host.docker.internal:9100` | PodMonitor |
| Scaling | không | HPA consumer bronze + dynamic allocation (AD7) |
