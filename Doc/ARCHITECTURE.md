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
  SL --> LAKE[("MinIO distributed ×4 (EC:2) — S3A<br/>Delta bronze/silver/gold + checkpoint + warehouse")]
  BL --> LAKE
  HMS["Hive Metastore ×2"] -.catalog.- BL
  SL --> CS[("Cassandra ×3<br/>serving views, RF=3")]
  BL --> CS
  CS --> API["Metrics API ×3 + Redis Sentinel cache"]
  API --> UI["Dashboard kiểu CryptoQuant"]
  CS -.snapshot.-> LAKE
```

- **Speed layer**: số tạm thời trong vài giây (alert Whale-to-Exchange, NetFlow cửa sổ 10p/1p).
- **Batch layer**: tính lại toàn bộ lịch sử → số chính thức ghi đè view (restatement, nhãn ví SCD2).
- **Serving**: Cassandra (NoSQL) — partition theo `(metric, asset, ngày)`, đọc/ghi `LOCAL_QUORUM`.
- **Lưu trữ lakehouse**: MinIO (S3-compatible, "HDFS hoặc tương đương") — lưu trữ phân tán 4 node, erasure coding;
  Spark chỉ làm compute, đọc/ghi qua S3A (`s3a://lakehouse/...`).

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
| MinIO 2025.7 (distributed) | 4 pod × 1 drive | 1 erasure set EC:2 (2 data + 2 parity), write quorum 3, read quorum 2; không có master — metadata đi cùng object; rải 2-1-1 theo zone, PDB maxUnavailable 1; tự heal (`mc admin heal`) | Mất 1 pod: vẫn đọc + ghi · mất 2 pod: chỉ đọc, ghi bị từ chối tới khi pod về |
| Cassandra 5.0 | 3 | NetworkTopologyStrategy RF=3, `system_auth` RF=3 | QUORUM 2/3 vẫn đạt |
| Redis 8.2 | 3 + Sentinel | Sentinel quorum 2 tự failover | Replica lên master |
| Hive Metastore | 2 | Stateless, state ở Postgres | Service bỏ pod chết |
| Postgres 17 | 1 | Metadata DB (Hive, Airflow) — điểm đơn, ghi nhận giới hạn | Mất catalog tạm thời |
| Spark (operator) | driver + executor | Checkpoint trên MinIO (S3A), task retry, dynamic allocation | Driver restart từ checkpoint |
| Airflow 3.2 | KubernetesExecutor | Mỗi task 1 pod; log đẩy về MinIO | Task chạy lại theo retry |

## 4. Bố cục dữ liệu

**MinIO** (Service `minio:9000`, console `:9001`; staging NodePort 31000/31001) — bucket tạo bởi Job `minio-setup`:

| Bucket | Nội dung | Bảo vệ |
|---|---|---|
| `lakehouse` | `lake/{bronze,silver,gold}` (Delta, `partitionBy`) · `checkpoints/` (Structured Streaming) · `warehouse/` (Hive, bảng `bucketBy`) | Versioning BẬT, ILM xóa bản cũ (noncurrent) sau 7 ngày |
| `cassandra-backup` | `nodetool snapshot` keyspace `smart_money` | |
| `airflow-logs` | Remote log task Airflow | |

Quyền tối thiểu: Spark + Hive Metastore dùng user `lakehouse` (Secret `lakehouse-s3`, policy `lakehouse-rw` chỉ trên bucket
`lakehouse`); root (`minio-credentials`) chỉ cho Job khởi tạo/quản trị. Spark 3.5.9 + `hadoop-aws` 3.3.4: path-style,
`LAKE_ROOT=s3a://lakehouse/lake`, `CHECKPOINT_ROOT=s3a://lakehouse/checkpoints`, khóa qua env `AWS_ACCESS_KEY_ID/SECRET`.

**Kafka topics** (RF=3, min ISR=2): `transfers.v1` 12p (key=address) · `transfers.v1.dlq` 3p (30 ngày) · `market.v1` 3p · `audit.v1` 3p (90 ngày) · `infra.smoke.v1`.

**Tính đúng trên object storage:**
- Delta trên S3A dùng `S3SingleDriverLogStore` mặc định — đúng vì **mỗi bảng Delta có đúng 1 job ghi**: stream sở hữu
  `bronze/transfers`, `bronze/market`, `gold/alerts_stream`; batch daily sở hữu `silver/*` và gold của nó; analytics sở
  hữu gold của nó; daily → analytics chạy tuần tự trong DAG. Nhiều cluster cùng ghi 1 bảng sẽ cần log store kiểu DynamoDB.
- MinIO nhất quán mạnh (read-after-write, list-after-write) → checkpoint streaming trên S3A đúng. "Rename" trên S3 =
  copy + delete (không nguyên tử, chậm hơn) — chấp nhận được vì mỗi thư mục checkpoint chỉ có 1 query.
- Exactly-once giữ nguyên: offset Kafka trong checkpoint (trên MinIO) + sink idempotent (Delta txn theo batchId, Cassandra upsert).
- Backup/restore: Delta time travel (``RESTORE TABLE delta.`s3a://…` TO VERSION AS OF n``) + MinIO object versioning
  (lấy lại object bị xóa/ghi đè); Cassandra snapshot vào `cassandra-backup`. DR offsite thật trên prod: `mc mirror`
  bucket `lakehouse` sang GCS khác region (tùy chọn, tốn credit).

## 5. Quan sát (Observability)

Prometheus scrape mọi ServiceMonitor/PodMonitor (Kafka JMX, Cassandra/Redis/Postgres exporter, MinIO `/minio/v2/metrics` (auth `public`), HMS qua JMX javaagent :9102, kafka-exporter cho consumer lag) → Grafana (`localhost:30300`). Alloy thu log pod + Kubernetes events → Loki. PrometheusRule: `MinioNodeOffline`, `MinioDriveOffline`, `MinioCapacityLow`, consumer lag cao, partition thiếu ISR.

## 6. Môi trường

| | dev | staging | prod |
|---|---|---|---|
| Hạ tầng | docker-compose | kind 1+3 node trên máy 32 GB | GKE regional 3 zone × 16 GB |
| Image | — | `localhost:5001` (registry kind) | Artifact Registry, multi-arch |
| Cấu hình | `.env` | `values-staging.yaml`, `overlays/staging` | `values-prod.yaml`, `overlays/prod` |
| Trạng thái | có sẵn | đã viết, kiểm chứng từng phần | chưa kiểm chứng |

## 7. Giới hạn đã biết

- Staging là "phân tán logic": 4 node là container trên cùng 1 máy — không chịu được hỏng máy host.
- Bản HA đầy đủ cần ~16–18 GB RAM trong Docker + ~25 GB đĩa trống (số đo trước khi thay lưu trữ ở §8 — cần đo lại, sẽ thấp hơn).
- Postgres metadata chạy 1 bản; TLS cho MinIO/S3A và TLS/SASL Kafka để ở T3.6.
- Delta trên S3A chỉ an toàn với 1 writer/bảng (xem §4); MinIO 4 pod rải 2-1-1 trên 3 zone → mất đúng zone chứa 2 pod
  thì lakehouse tạm chỉ đọc (drill 07 mô phỏng).

## 8. Quyết định: vì sao bỏ HDFS và ZooKeeper

Bản đầu dùng HDFS HA (2 NameNode + 3 JournalNode + 3 DataNode + ZKFC) và ZooKeeper ×3 chỉ để bầu NameNode active
(Kafka 4.0 chạy KRaft, không cần ZooKeeper). Đã thay bằng MinIO distributed vì:
- **Ít thành phần hơn**: bỏ 11 pod JVM (2 NN + 3 JN + 3 DN + 3 ZK), thay bằng 4 pod MinIO → tiết kiệm ≈ 6 Gi RAM mỗi
  worker kind và tương ứng trên GKE; không còn image Hadoop tự build, chart ZooKeeper.
- **Vẫn đáp ứng "HDFS hoặc tương đương"**: lưu trữ phân tán 4 node, erasure coding EC:2 thay cho replication 3
  (tốn 2× thay vì 3× dung lượng), tự heal, không có điểm đơn NameNode.
- **Đánh đổi** (ghi vào Lessons Learned): S3 không có rename nguyên tử → Delta cần quy tắc 1 writer/bảng; partition/bucketing
  vẫn giữ qua Delta `partitionBy` + Hive `bucketBy` trên warehouse s3a.
