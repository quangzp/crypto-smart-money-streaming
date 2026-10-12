# Kiến trúc — Smart Money Platform (Lambda trên Kubernetes)

## 1. Tổng thể (Lambda)

```mermaid
flowchart LR
  subgraph SRC["Nguồn"]
    SIM["Simulator — Data API v1<br/>(Etherscan replay)"]
    BULK["AWS Public Blockchain<br/>(Parquet lịch sử ETH)"]
    MKT["Binance public API<br/>giá · funding · OI"]
  end
  SIM --> POL["Poller (Deployment, HPA)<br/>quality gate · DLQ"]
  MKT --> POL
  POL --> K["Kafka 4.0 KRaft ×3<br/>transfers.v1 (12p) · market.v1 · dlq · audit"]
  K --> SL["SPEED — Spark Structured Streaming<br/>watermark · state · exactly-once"]
  BULK --> BL["BATCH — Spark (Airflow lập lịch)<br/>restatement · MLlib · GraphFrames"]
  SL --> HDFS[("HDFS HA<br/>Delta bronze/silver/gold + checkpoint")]
  BL --> HDFS
  HMS["Hive Metastore ×2"] -.catalog.- BL
  SL --> CS[("Cassandra ×3<br/>serving views, RF=3")]
  BL --> CS
  CS --> API["Metrics API ×3 + Redis Sentinel cache"]
  API --> UI["Dashboard kiểu CryptoQuant"]
  HDFS -.snapshot.-> MINIO[("MinIO — backup / log archive")]
```

- **Speed layer**: số tạm thời trong vài giây (alert Whale-to-Exchange, NetFlow cửa sổ 10p/1p).
- **Batch layer**: tính lại toàn bộ lịch sử → số chính thức ghi đè view (restatement, nhãn ví SCD2).
- **Serving**: Cassandra (NoSQL) — partition theo `(metric, asset, ngày)`, đọc/ghi `LOCAL_QUORUM`.

## 2. Topology Kubernetes (staging = kind trên 1 máy)

| Node | Zone | Vai trò |
|---|---|---|
| control-plane | zone-cp | API server, etcd (taint, không chạy workload) |
| worker / worker2 / worker3 | zone-a / b / c | Mỗi node 1 bản sao của mọi thành phần HA; allocatable ≈ 6 GiB / 2.5 CPU |

Namespace: `smart-money` (dữ liệu + job + Airflow) · `spark-operator` · `monitoring`.
Pod Security Admission: `baseline` cho smart-money/spark-operator, `privileged` cho monitoring.
PriorityClass: `critical` (kho dữ liệu) > `streaming` > `batch` (không preempt).

## 3. Thành phần và cơ chế HA

| Thành phần | Bản sao | Cơ chế | Mất 1 node |
|---|---|---|---|
| Kafka 4.0 (KRaft) | 3 combined | RF=3, min ISR=2, acks=all, unclean election tắt | Leader chuyển, vẫn đọc/ghi |
| HDFS NameNode | 2 (active/standby) + ZKFC | QJM 3 JournalNode, ZooKeeper bầu active | Standby lên active ~vài chục giây |
| HDFS DataNode | 3 | Replication 3, rack awareness theo zone | Đọc từ 2 bản còn lại; dead sau 2.5 phút |
| ZooKeeper | 3 | Quorum 2/3 (chỉ cho HDFS HA) | Vẫn đạt quorum |
| Cassandra 5.0 | 3 | NetworkTopologyStrategy RF=3, `system_auth` RF=3 | QUORUM 2/3 vẫn đạt |
| Redis 8.2 | 3 + Sentinel | Sentinel quorum 2 tự failover | Replica lên master |
| Hive Metastore | 2 | Stateless, state ở Postgres | Service bỏ pod chết |
| Postgres 17 | 1 | Metadata DB (Hive, Airflow) — điểm đơn, ghi nhận giới hạn | Mất catalog tạm thời |
| Spark (operator) | driver + executor | Checkpoint HDFS, task retry, dynamic allocation | Driver restart từ checkpoint |
| Airflow 3.2 | KubernetesExecutor | Mỗi task 1 pod; log đẩy về MinIO | Task chạy lại theo retry |

## 4. Bố cục dữ liệu

**HDFS** (`hdfs://smartmoney`, quyền theo group `hadoop`):
`/raw` (bất biến) · `/lake/{bronze,silver,gold}` (Delta) · `/checkpoints` · `/warehouse` (Hive, bucketed) · snapshot bật cho `/lake`, `/raw`.

**Kafka topics** (RF=3, min ISR=2): `transfers.v1` 12p (key=address) · `transfers.v1.dlq` 3p (30 ngày) · `market.v1` 3p · `audit.v1` 3p (90 ngày) · `infra.smoke.v1`.

**MinIO buckets**: `hdfs-backup` · `cassandra-backup` · `airflow-logs`.

## 5. Quan sát (Observability)

Prometheus scrape mọi ServiceMonitor/PodMonitor (Kafka JMX, Cassandra/Redis/Postgres/ZK exporter, HDFS + HMS qua JMX javaagent :9102, kafka-exporter cho consumer lag) → Grafana (`localhost:30300`). Alloy thu log pod + Kubernetes events → Loki. PrometheusRule: không có NameNode active, block mất/thiếu bản sao, consumer lag cao, partition thiếu ISR.

## 6. Môi trường

| | dev | staging | prod |
|---|---|---|---|
| Hạ tầng | docker-compose | kind 1+3 node trên máy 32 GB | GKE regional 3 zone × 16 GB |
| Image | — | `localhost:5001` (registry kind) | Artifact Registry, multi-arch |
| Cấu hình | `.env` | `values-staging.yaml`, `overlays/staging` | `values-prod.yaml`, `overlays/prod` |
| Trạng thái | có sẵn | đã viết, kiểm chứng từng phần | chưa kiểm chứng |

## 7. Giới hạn đã biết

- Staging là "phân tán logic": 4 node là container trên cùng 1 máy — không chịu được hỏng máy host.
- Bản HA đầy đủ cần ~16–18 GB RAM trong Docker + ~25 GB đĩa trống.
- Postgres metadata chạy 1 bản; Kerberos cho HDFS ngoài phạm vi; TLS/SASL Kafka để ở T3.6.
