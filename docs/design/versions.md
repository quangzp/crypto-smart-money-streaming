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
