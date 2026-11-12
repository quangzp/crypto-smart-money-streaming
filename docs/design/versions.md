# Version Pins — T1.7 (INFRA FREEZE theo AD6)

> Pin mọi thành phần trước đầu tuần 2. Sau freeze: chỉ viết artifact, không nâng version.
> Đổi version sau freeze = hỏi cả team + ghi vào bảng "Thay đổi" cuối file.
> Nguồn: `docs/design/infra-ram.md` (đo T1.4, 2026-09-28) · `pyproject.toml` 2 module · CI.
>
> **2026-10-14 — K8s dời về Phase 4 (plan.md AD4):** §1, §2, §6 là pin của **phase K8s** — giữ nguyên làm mốc, áp dụng lại ở T4.0a (manifest/values/`infra-ram.md` khôi phục từ commit `9dffb0f`). Môi trường hiện hành tuần 4–6: **§7 docker compose local**.

## 1. Cluster & tooling (chốt từ T1.4) — *phase K8s (T4.0a)*

| Thành phần | Version | Ghi chú |
|---|---|---|
| kind | v0.33.0 | |
| Node image | `kindest/node:v1.34.0` | |
| helm | v4.3.0 | |
| kubectl | v1.30.2 | kèm Docker Desktop |
| Docker Desktop | 27.2.0 | WSL2, VM cap 12.4 GB |
| StorageClass | `standard` (local-path) | ship sẵn kind ≥0.33 |

## 2. Helm charts + images (catalog `bitnamilegacy` frozen) — *phase K8s (T4.0a)*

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
| ruff | ==0.14.8 (pin T2.3a, 2026-10-13) | dev, cả 2 module + CI + pre-commit |
| prometheus-client | ≥0.21 (build 0.26.0) | platform (metrics batch ingest `sm_ingest_*`) |

Chính sách: pyproject giữ range floor; version thực tế do CI resolve. Sau freeze, chốt
exact pin bằng lock file (uv/pip-tools) tại T2.5 khi thêm GE + metrics vào CI — thay đổi
dependency từ đó phải qua review cả team.

## 4. Spark + Delta runtime (chốt tại T2.3, 2026-10-13)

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

## 5. CI (`.github/workflows/ci.yml`)

| Thành phần | Pin |
|---|---|
| `actions/checkout` | v4 |
| `actions/setup-python` | v5 |
| `python-version` | "3.12" |
| lint job | `pip install "ruff==0.14.8"` + `ruff check .` + `ruff format --check .` |
| test jobs | pytest trong `simulator/` và `batch/` |
| docker job | build `batch/Dockerfile` |

## 6. Monitoring stack (chốt tại T2.5, 2026-10-13) — *tích hợp cuối cùng, sau K8s (T4.8)*

Namespace riêng `monitoring` (không ăn quota `smart-money`). Values: `infra/helm/values-monitoring.yaml`,
`values-loki.yaml`, `values-kafka-exporter.yaml`. Install idempotent trong `scripts/cluster-up.ps1` (bước 8a–8c).

| Chart | Version | App / Image pin | Ghi chú |
|---|---|---|---|
| `prometheus-community/kube-prometheus-stack` | 92.3.0 | Prometheus v0.94.1 · Grafana 12.x | Alertmanager tắt, defaultRules tắt, retention 6h, storage emptyDir (skeleton — Risk #1 giảm RAM) |
| `grafana/loki` | 7.3.0 | Loki 3.6.12 | SingleBinary 1, schema TSDB v13 filesystem, retention 24h, caches tắt (mặc định requests ~9.6Gi vượt trần node) |
| `prometheus-community/prometheus-kafka-exporter` | 4.0.0 | `danielqsj/kafka-exporter:v1.9.0` (upstream, né catalog Bitnami) | consumer lag per group/topic |

- Scrape: PodMonitor `smart-money/poller` (port `metrics` 9100, `sm_poller_*`) + ServiceMonitor
  kafka-exporter. kps set `podMonitorSelectorNilUsesHelmValues: false` → nhận mọi monitor.
- 4 target control-plane (etcd/scheduler/controller-manager/proxy) tắt scrape — kind chạy
  static pod ngoài mạng node, luôn down.
- Dashboard: `infra/k8s/grafana-dashboard-cp1.yaml` (ConfigMap label `grafana_dashboard: "1"`,
  uid `sm-cp1`); datasource Prometheus uid `prometheus` + Loki (auto-provision kps).
- Grafana dev: `kubectl -n monitoring port-forward svc/kps-grafana 3300:80` → http://127.0.0.1:3300 (admin/admin).

## 7. Local stack — docker compose (môi trường chính tuần 4–6, từ 2026-10-14)

File: `docker-compose.dev.yml` · runbook: `docs/design/local-run.md`. Chỉ stateful services trong compose; ứng dụng chạy trên host. **Observability không có ở local** — tích hợp cuối cùng sau K8s (T4.8, dùng pin §6).

| Service | Image pin | Profile | Ghi chú |
|---|---|---|---|
| kafka | `apache/kafka:4.0.0` | platform | KRaft 1 node; listener EXTERNAL `localhost:9092` (host) + INTERNAL `kafka:19092` (container) |
| kafka-init | `apache/kafka:4.0.0` | platform | topic `transfers.v1` (12p), `alerts.v1` (3p) — không còn `.dlq` (2026-10-15) |
| minio | `bitnamilegacy/minio:2025.7.23-debian-12-r3` | platform | MinIO 2025.7.23 — `minio/minio` upstream đã gỡ khỏi Docker Hub/quay nên dùng catalog `bitnamilegacy` (như K8s CP1); data `/bitnami/minio/data` |
| minio-init | `bitnamilegacy/minio-client:2025.7.21-debian-12-r2` | platform | bucket `raw`, `bronze`, `silver`, `gold` |
| postgres | `postgres:17.4-alpine` | platform | db `smart_money` |
| spark-job | `smbatch:0.1.0-spark` (build `batch/Dockerfile.spark` — base `python:3.12-slim-bookworm` + `default-jre-headless` = OpenJDK 17) | jobs | job Spark silver / registry + gold, `s3a` qua `hadoop-aws:3.3.4`; cùng image cho K8s (T4.0b) |

Kafka/MinIO/Postgres cùng version app với chart §2 → hành vi khớp khi lên K8s.

## Thay đổi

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
