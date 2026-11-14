# Versions — INFRA FREEZE (T1.7)

> Nguồn sự thật: [`infra/versions.env`](../../infra/versions.env). File này giải thích **vì sao** chọn từng version.
> Đổi version = sửa `versions.env` + ghi lý do ở đây + chạy `./scripts/smoke-test.sh`.

## Nền tảng

| Thành phần | Version | Lý do |
|---|---|---|
| kind / node | 0.33.0 / `kindest/node:v1.34.0` | Giữ node image đã kiểm chứng ở T1.4 |
| Helm | 4.3.0 | Bản đi kèm Homebrew lúc dựng |

## Dịch vụ (Helm chart → app)

| Chart | App | Ghi chú |
|---|---|---|
| bitnami/kafka 32.4.3 | Kafka 4.0.0 (KRaft) | KRaft — không cần ZooKeeper |
| bitnami/cassandra 12.3.11 | 5.0.5 | Bản cuối có image trong `bitnamilegacy` |
| bitnami/redis 22.0.7 | 8.2.1 + Sentinel | Chart 23.x trỏ tag `latest` (catalog mới, không công khai) |
| bitnami/postgresql 16.4.14 | 17.4 | Chart 18.x đi với PG 18.6 (không có trong legacy) |
| bitnami/minio 17.0.21 | 2025.7.23 | Lưu trữ chính lakehouse (distributed 4 node, EC:2) |
| kubeflow/spark-operator 2.5.2 | | CRD `SparkApplication` v1beta2 |
| apache-airflow/airflow 1.22.0 | Airflow 3.2.2 | Airflow 2.x đã hết hỗ trợ |
| kube-prometheus-stack 91.9.0 | Prometheus Operator 0.94.1 | |
| grafana/loki 7.3.0 | Loki 3.6.12 | SingleBinary, filesystem |
| grafana/alloy 1.13.0 | Alloy 1.20.0 | Promtail đã ngừng phát triển |
| prometheus-kafka-exporter 4.0.0 | 1.9.0 | Consumer lag |
| metrics-server 3.14.0 | 0.9.0 | |

**Image Bitnami:** từ 28/08/2025 catalog công khai bị thu hẹp → mọi image pin về `bitnamilegacy/*` (đóng băng, tái lập được), kèm `global.security.allowInsecureImages: true`.

## Image tự build (`infra/images/`)

| Image | Base | Lý do |
|---|---|---|
| `hive-metastore:3.1.3-2` | eclipse-temurin:8-jre-jammy | HMS 4.x bỏ Thrift API mà Spark 3.5 (Hive client 2.3.9) cần; thay guava-19 → guava-27; Java 8 (HMS 3.1.3 chỉ hỗ trợ Java 8); tarball Hadoop 3.3.6 chỉ lấy thư viện client + `hadoop-aws` (warehouse `s3a://lakehouse/warehouse`) |
| `spark:3.5.9-3` | python:3.12-slim-bookworm | Python 3.12 đồng bộ `platform/`; 3.5.9 có trên CDN; `-2` = thêm setuptools (shim distutils cho pyspark.ml); `-3` = thêm `hadoop-aws` 3.3.4 + `aws-java-sdk-bundle` 1.12.262 (S3A → MinIO) |
| `spark-jobs:0.2.0-2` | spark:3.5.9-3 | Runtime Spark + code `smplatform` + danh bạ ví; tách để đổi code job không build lại tầng JDK/jar |
| `airflow:3.2.2-1` | apache/airflow:3.2.2-python3.12 | DAG đóng gói trong image |

Đã bỏ (13/10/2026): chart `bitnami/zookeeper` và image `hadoop` — lakehouse chuyển sang MinIO, lý do ở [`Doc/ARCHITECTURE.md` §8](../../Doc/ARCHITECTURE.md).

Jar trong image Spark: Delta 3.3.2 · spark-sql-kafka 3.5.9 + kafka-clients 3.4.1 · Spark Cassandra Connector 3.5.1 · GraphFrames 0.9.3 · hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262 (khớp Hadoop client 3.3.4 đi kèm Spark 3.5).
Python: numpy 1.26.4 (PySpark 3.5 chưa hợp numpy 2) · pandas 2.2.3 · pyarrow 17.0.0.

## Nguồn tải tarball

archive.apache.org rất chậm (~180 KB/s) và chỉ tới được qua IPv6 từ một số mạng VN → `build-images.sh` thử dlcdn/mirror trước, archive sau, luôn kiểm SHA-512/256 chính thức của Apache.

## Luồng Batching (`batch/`, package `smbatch`)

> Phần dưới giữ từ `feature/architect` (T1.7/T2.3): pin Python/Spark của `batch/` và compose local. Pin hạ tầng/K8s theo các mục phía trên.

### B3. Application (Python)

| Thành phần | Pin | Nơi khai báo |
|---|---|---|
| Python | ≥3.12 (CI chạy 3.12) | `requires-python` cả 2 module |
| pydantic | ≥2.9 | cả 2 module |
| pyyaml | ≥6.0 | cả 2 module |
| httpx | ≥0.27 | simulator |
| tenacity | ≥9.0 | simulator |
| fastapi | ≥0.115 | simulator |
| uvicorn | ≥0.30 | simulator |
| deltalake (delta-rs) | ≥1.0,<2 — đang 1.6.6 | batch (T1.6) |
| pyarrow | ≥18 | batch (T1.6) |
| pytest | ≥8.3 | dev, cả 2 module |
| ruff | ==0.14.8 (pin T2.3a, 2026-10-13) | dev, cả 2 module + CI + pre-commit |
| prometheus-client | ≥0.21 (build 0.26.0) | batch (metrics batch ingest `sm_ingest_*`) |

Chính sách: pyproject giữ range floor; version thực tế do CI resolve. Sau freeze, chốt
exact pin bằng lock file (uv/pip-tools) tại T2.5 khi thêm GE + metrics vào CI — thay đổi
dependency từ đó phải qua review cả team.

### B4. Spark + Delta runtime (chốt tại T2.3, 2026-10-13)

| Thành phần | Pin | Nơi khai báo |
|---|---|---|
| pyspark | `>=3.5.3,<3.6` (dev build thực tế 3.5.9; Delta 3.3 cần ≥3.5.3) | `batch/pyproject.toml` extras `spark` + `dev` |
| delta-spark | `==3.3.2` (2026-11-12, thống nhất với nhánh Real-time; trước đó 3.2.1) | như trên |
| Java (dev host) | 11.0.0.2 (JAVA_HOME sẵn có) — Spark 3.5 hỗ trợ 8/11/17 | cluster image sẽ dùng 17 |
| winutils/hadoop.dll | cdarlint hadoop-3.3.6 → `~/.smbatch/hadoop-3.3.6` | chỉ Windows dev (`scripts/setup-spark-windows.ps1`) |
| delta jars local | Maven Central → `~/.smbatch/delta-jars` (SPARK_DELTA_JARS) | chỉ Windows dev; CI/cluster resolve qua `configure_spark_with_delta_pip` (Maven) |

- Catalog class Delta 3.x: `spark.sql.catalog.spark_catalog =
  org.apache.spark.sql.delta.catalog.DeltaCatalog` (class cũ
  `io.delta.sql.DeltaSparkSessionCatalog` của Delta 1.x đã bỏ).
- Protocol tương thích 2 chiều với delta-rs 1.6.6 — đã test: silver (Spark
  ghi) đọc bằng delta-rs, bronze (delta-rs ghi) đọc bằng Spark (T2.3).
- hadoop-aws (checkpoint `s3a://` thật) thêm tại CP1 khi chạy trên MinIO;
  `s3://` → `s3a://` chuẩn hóa sẵn trong `smbatch.spark`.

### B5. CI (`.github/workflows/ci.yml`)

| Thành phần | Pin |
|---|---|
| `actions/checkout` | v4 |
| `actions/setup-python` | v5 |
| `python-version` | "3.12" |
| lint job | `pip install "ruff==0.14.8"` + `ruff check .` + `ruff format --check .` |
| test jobs | pytest `simulator/` (`ci.yml`), `batch/` (`batch.yml`), `platform/` (`ci.yml`) |
| docker job | build `batch/Dockerfile` + `batch/Dockerfile.spark` (`batch.yml`) |

### B7. Local stack — docker compose (môi trường chính tuần 4–6, từ 2026-10-14)

File: `docker-compose.dev.yml` · runbook: `docs/design/local-run.md`. Chỉ stateful services trong compose; ứng dụng chạy trên host. **Observability không có ở local** — tích hợp cuối cùng sau K8s (T4.8, dùng pin §6).

| Service | Image pin | Profile | Ghi chú |
|---|---|---|---|
| kafka | `apache/kafka:4.0.0` | platform | KRaft 1 node; listener EXTERNAL `localhost:9092` (host) + INTERNAL `kafka:19092` (container) |
| kafka-init | `apache/kafka:4.0.0` | platform | topic `transfers.v1` (12p), `alerts.v1` (3p) — không còn `.dlq` (2026-10-15) |
| minio | `bitnamilegacy/minio:2025.7.23-debian-12-r3` | platform | MinIO 2025.7.23 — `minio/minio` upstream đã gỡ khỏi Docker Hub/quay nên dùng catalog `bitnamilegacy` (như K8s CP1); data `/bitnami/minio/data` |
| minio-init | `bitnamilegacy/minio-client:2025.7.21-debian-12-r2` | platform | bucket `lakehouse` (batch ghi `lake/batch/...`) |
| postgres | `postgres:17.4-alpine` | platform | db `smart_money` |
| spark-job (`batch/compose.batch.yml`) | `smbatch:0.1.0-spark` (build `batch/Dockerfile.spark` — base `python:3.12-slim-bookworm` + `default-jre-headless` = OpenJDK 17) | jobs | job Spark silver / registry + gold, `s3a` qua `hadoop-aws:3.3.4`; cùng image cho K8s (T4.0b) |

Kafka/MinIO/Postgres cùng version app với chart §2 → hành vi khớp khi lên K8s.

### Thay đổi (luồng Batching)

- 2026-10-10: khởi tạo từ `infra-ram.md` §2 + pyproject; T1.6 thêm deltalake + pyarrow.
- 2026-10-13: T2.3 chốt pin §4 (pyspark 3.5.x + delta-spark 3.2.x + dev extras);
  CI platform job thêm setup-java temurin 17 (chạy spark tests).
- 2026-10-13: T2.3a pin ruff ==0.14.8 (CI + dev deps + pre-commit rev) — lint job
  cũ `pip install --upgrade ruff` tự đỏ khi ruff phát hành rule mới.
- 2026-10-13: T2.5 thêm §6 monitoring stack (kps 92.3.0 / loki 7.3.0 /
  prometheus-kafka-exporter 4.0.0) + prometheus-client ≥0.21 (poller metrics).
- 2026-10-14: K8s dời về Phase 4 — §1/§2/§6 thành pin phase K8s; thêm §7 local compose
  (thêm prometheus v3.5.0 + grafana 12.1.0 thay kps ở local; không đổi version Kafka/MinIO/Postgres).
- 2026-10-14 (2): observability dời về cuối, sau K8s (T4.8) — gỡ prometheus/grafana/kafka-exporter
  khỏi compose local (cấu hình cũ ở commit 35ab93e); §6 giữ làm pin cho T4.8.
- 2026-11-12: gộp với nhánh Real-time (`dev_manh`): pin hạ tầng/K8s theo phần trên (`infra/versions.env`); batch nâng `delta-spark` 3.3.2, gỡ `kafka-python`, bucket `lakehouse`.
