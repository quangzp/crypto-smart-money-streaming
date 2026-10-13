# Version Pins — T1.7 (INFRA FREEZE theo AD6)

> Pin mọi thành phần trước đầu tuần 2. Sau freeze: chỉ viết artifact, không nâng version.
> Đổi version sau freeze = hỏi cả team + ghi vào bảng "Thay đổi" cuối file.
> Nguồn: `docs/design/infra-ram.md` (đo T1.4, 2026-09-28) · `pyproject.toml` 2 module · CI.

## 1. Cluster & tooling (chốt từ T1.4)

| Thành phần | Version | Ghi chú |
|---|---|---|
| kind | v0.33.0 | |
| Node image | `kindest/node:v1.34.0` | |
| helm | v4.3.0 | |
| kubectl | v1.30.2 | kèm Docker Desktop |
| Docker Desktop | 27.2.0 | WSL2, VM cap 12.4 GB |
| StorageClass | `standard` (local-path) | ship sẵn kind ≥0.33 |

## 2. Helm charts + images (catalog `bitnamilegacy` frozen)

| Chart | Version | App |
|---|---|---|
| `bitnami/kafka` | 32.4.3 | Kafka 4.0.0 (KRaft combined, 1 broker) |
| `bitnami/minio` | 17.0.21 | MinIO 2025.7.23 (+ console 2.0.2) |
| `bitnami/postgresql` | 16.4.14 | PostgreSQL 17.4.0 |
| `metrics-server` | 3.14.0 | v0.9.0 |

Image tags pin `bitnamilegacy` (frozen catalog — bitnami/containers#83267): bảng đầy đủ tại
`docs/design/infra-ram.md` §2. Chart postgres giữ 16.4.14 (pre-freeze) vì chart 18.x pair
với PG 18.6 post-freeze.

## 3. Application (Python)

| Thành phần | Pin | Nơi khai báo |
|---|---|---|
| Python | ≥3.12 (CI chạy 3.12) | `requires-python` cả 2 module |
| pydantic | ≥2.9 | cả 2 module |
| pyyaml | ≥6.0 | cả 2 module |
| httpx | ≥0.27 | simulator |
| tenacity | ≥9.0 | simulator |
| fastapi | ≥0.115 | simulator |
| uvicorn | ≥0.30 | simulator |
| deltalake (delta-rs) | ≥1.0,<2 — đang 1.6.6 | platform (T1.6) |
| pyarrow | ≥18 | platform (T1.6) |
| pytest | ≥8.3 | dev, cả 2 module |
| ruff | ≥0.8 | dev, cả 2 module |

Chính sách: pyproject giữ range floor; version thực tế do CI resolve. Sau freeze, chốt
exact pin bằng lock file (uv/pip-tools) tại T2.5 khi thêm GE + metrics vào CI — thay đổi
dependency từ đó phải qua review cả team.

## 4. Spark + Delta runtime (chốt tại T2.3, 2026-10-13)

| Thành phần | Pin | Nơi khai báo |
|---|---|---|
| pyspark | `>=3.5.1,<3.6` (dev build thực tế 3.5.9) | `platform/pyproject.toml` extras `spark` + `dev` |
| delta-spark | `>=3.2,<3.3` (3.2.1) | như trên |
| Java (dev host) | 11.0.0.2 (JAVA_HOME sẵn có) — Spark 3.5 hỗ trợ 8/11/17 | cluster image sẽ dùng 17 |
| winutils/hadoop.dll | cdarlint hadoop-3.3.6 → `~/.smplatform/hadoop-3.3.6` | chỉ Windows dev (`scripts/setup-spark-windows.ps1`) |
| delta jars local | Maven Central → `~/.smplatform/delta-jars` (SPARK_DELTA_JARS) | chỉ Windows dev; CI/cluster resolve qua `configure_spark_with_delta_pip` (Maven) |

- Catalog class Delta 3.x: `spark.sql.catalog.spark_catalog =
  org.apache.spark.sql.delta.catalog.DeltaCatalog` (class cũ
  `io.delta.sql.DeltaSparkSessionCatalog` của Delta 1.x đã bỏ).
- Protocol tương thích 2 chiều với delta-rs 1.6.6 — đã test: silver (Spark
  ghi) đọc bằng delta-rs, bronze (delta-rs ghi) đọc bằng Spark (T2.3).
- hadoop-aws (checkpoint `s3a://` thật) thêm tại CP1 khi chạy trên MinIO;
  `s3://` → `s3a://` chuẩn hóa sẵn trong `smplatform.stream.job`.

## 5. CI (`.github/workflows/ci.yml`)

| Thành phần | Pin |
|---|---|
| `actions/checkout` | v4 |
| `actions/setup-python` | v5 |
| `python-version` | "3.12" |
| lint job | `ruff check .` + `ruff format --check .` |
| test jobs | pytest trong `simulator/` và `platform/` |
| docker job | build `platform/Dockerfile` |

## Thay đổi

- 2026-10-10: khởi tạo từ `infra-ram.md` §2 + pyproject; T1.6 thêm deltalake + pyarrow.
- 2026-10-13: T2.3 chốt pin §4 (pyspark 3.5.x + delta-spark 3.2.x + dev extras);
  CI platform job thêm setup-java temurin 17 (chạy spark tests).
