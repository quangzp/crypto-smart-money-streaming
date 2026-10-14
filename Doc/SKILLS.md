# SKILLS — kỹ năng thể hiện trong dự án

| Yêu cầu môn học | Kỹ năng / công nghệ | Nơi thể hiện |
|---|---|---|
| Kiến trúc Lambda | Batch + speed layer, restatement, serving view | `Doc/ARCHITECTURE.md` |
| HDFS hoặc tương đương (ch.3) | MinIO distributed 4 node, erasure coding EC:2 (thay replication 3), tự heal, versioning | `infra/helm/minio`, `jobs/minio-setup.yaml` |
| Hệ sinh thái Hadoop (ch.2) | Hive Metastore (Hadoop client libs), Spark S3A (`hadoop-aws`), image tự build đa kiến trúc | `infra/images/` |
| NoSQL (ch.4) | Cassandra RF=3, LOCAL_QUORUM, CAP tunable; Redis Sentinel | `infra/helm/cassandra`, `redis` |
| Message queue (ch.5) | Kafka KRaft ×3, RF=3/min ISR 2, DLQ, partition = trần song song | `infra/helm/kafka`, `jobs/kafka-topics.yaml` |
| Spark batch (ch.6) | Window (cumsum, row_number), pivot/stack, pandas UDAF (HHI), broadcast/sort-merge join, bucketing (HMS), AQE | `smplatform/processing/batch/daily.py` |
| Streaming (ch.7) | 7 query append/update/complete, watermark + dropDuplicates, cửa sổ trượt 10p/1p, effectively-once | `smplatform/processing/speed/stream.py` |
| Phân tích (ch.9) | KMeans (MLlib), PageRank + motif dump nhiều bước (GraphFrames), tương quan trễ, hit-rate | `smplatform/processing/batch/analytics.py` |
| Serving + dashboard | Cassandra query-first, FastAPI 3 replica + Redis Sentinel, React/ECharts kiểu CryptoQuant | `smplatform/serving/`, `platform/web/` |
| Kubernetes | StatefulSet, PDB, anti-affinity, PriorityClass, ResourceQuota, PSA | `infra/k8s/` |
| Cấu hình theo môi trường | Helm values + Kustomize overlay dev/staging/prod | `infra/helm/*/values-*.yaml` |
| Orchestration | Airflow 3 KubernetesExecutor → SparkApplication | `platform/dags/` |
| Monitoring | Prometheus, Grafana, Loki, Alloy, JMX exporter, alert rules | `infra/helm/kube-prometheus-stack` |
| Bảo mật | Secret ngẫu nhiên ngoài git, RBAC tối thiểu, non-root, seccomp | `scripts/lib/secrets.sh` |
| Chịu lỗi | Quorum mọi tầng (2/3, MinIO 3/4), Delta time travel + MinIO versioning, 11 drill | `Doc/ARCHITECTURE.md` §3 |
| Vận hành | Script idempotent, registry mirror, pin version, checksum | `scripts/`, `infra/versions.env` |

Kỹ năng gỡ lỗi thực tế: IPv4/IPv6 khi build, distutils trên Python 3.12, HMS 4 ↔ Spark 3.5,
kind không chia tài nguyên, swap macOS làm đầy đĩa — chi tiết ở `Doc/IMPLEMENTATION.md` §4.
