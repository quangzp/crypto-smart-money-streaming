# SKILLS — kỹ năng thể hiện trong dự án

| Yêu cầu môn học | Kỹ năng / công nghệ | Nơi thể hiện |
|---|---|---|
| Kiến trúc Lambda | Batch + speed layer, restatement, serving view | `Doc/ARCHITECTURE.md` |
| HDFS (ch.3) | NameNode HA (QJM + ZKFC), replication 3, rack awareness, snapshot | `infra/k8s/base/hdfs/` |
| Hệ sinh thái Hadoop (ch.2) | Hive Metastore, ZooKeeper, image Hadoop tự build đa kiến trúc | `infra/images/` |
| NoSQL (ch.4) | Cassandra RF=3, LOCAL_QUORUM, CAP tunable; Redis Sentinel | `infra/helm/cassandra`, `redis` |
| Message queue (ch.5) | Kafka KRaft ×3, RF=3/min ISR 2, DLQ, partition = trần song song | `infra/helm/kafka`, `jobs/kafka-topics.yaml` |
| Spark batch (ch.6) | Window, pivot, UDAF/UDF, broadcast/sort-merge join, bucketing (HMS), AQE | image `smart-money/spark` |
| Streaming (ch.7) | Structured Streaming, watermark, state, exactly-once qua checkpoint HDFS | spark-operator + `/checkpoints` |
| Phân tích (ch.9) | MLlib, GraphFrames (motif dump nhiều bước), chuỗi thời gian | jar + Python trong image Spark |
| Kubernetes | StatefulSet, PDB, anti-affinity, PriorityClass, ResourceQuota, PSA | `infra/k8s/` |
| Cấu hình theo môi trường | Helm values + Kustomize overlay dev/staging/prod | `infra/helm/*/values-*.yaml` |
| Orchestration | Airflow 3 KubernetesExecutor → SparkApplication | `platform/dags/` |
| Monitoring | Prometheus, Grafana, Loki, Alloy, JMX exporter, alert rules | `infra/helm/kube-prometheus-stack` |
| Bảo mật | Secret ngẫu nhiên ngoài git, RBAC tối thiểu, non-root, seccomp | `scripts/lib/secrets.sh` |
| Chịu lỗi | Quorum 2/3 mọi tầng, backup sang MinIO, diễn tập kill node | `Doc/ARCHITECTURE.md` §3 |
| Vận hành | Script idempotent, registry mirror, pin version, checksum | `scripts/`, `infra/versions.env` |

Kỹ năng gỡ lỗi thực tế: IPv4/IPv6 khi build, distutils trên Python 3.12, HMS 4 ↔ Spark 3.5,
kind không chia tài nguyên, swap macOS làm đầy đĩa — chi tiết ở `Doc/IMPLEMENTATION.md` §4.
