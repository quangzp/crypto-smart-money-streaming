# Số liệu chạy trên AWS EKS (21/12/2026)

Hệ thống: EKS 1.35, 6 máy `m7i-flex.large` (2 vCPU, 8 GB) chia 3 AZ, region Sydney; job batch chạy thêm 1 máy Spot.
Dữ liệu: **mẫu** (simulator, 60 ngày), nạp dồn một lượt, sau đó không có giao dịch mới. Chưa đo với Ethereum thật.
Nguồn: Prometheus, tạo bằng `scripts/export-metrics.mjs`. Chuỗi theo thời gian (30 s/điểm) nằm trong các file CSV cùng thư mục trên máy người chạy (`.gitignore` bỏ qua `*.csv`).

## Kết quả chính

| Chỉ số | AWS 21/12 |
|---|---|
| Giao dịch xử lý | khoảng 71.900 (73.074 bản ghi trên `transfers.v1`) |
| Tốc độ nạp cao nhất | 107 bản ghi/s |
| `bronze` cao nhất | 325 dòng/s |
| `silver_gold` cao nhất | 132 dòng/s |
| Lô `fast_alerts` | p50 8,5 s · p95 14,6 s |
| Lô `bronze` | p50 12,0 s · p95 25,2 s |
| Lô `silver_gold` | p50 120 s · p95 282 s, **chỉ 6 lô nên là số thô** |
| Lô `silver_gold` lỗi | 0 |
| Job hằng ngày | 10 phút 40 giây (`gold_wallets` 5:38, `analytics` 4:54) |
| API gọi từ Internet (5 API × 20 lần) | p50 0,29–0,44 s · p95 0,32–0,47 s · 0 lỗi |

## Cách đọc cho đúng

- p50/p95 của Spark nội suy từ histogram và tính cả lúc nạp dồn; không phải độ trễ cảnh báo đầu-cuối.
- Độ trễ API từ Internet đo từ một máy ở Việt Nam, 5 luồng song song; có cache 30 s phía server. Đây không phải thử tải.
- API trong Prometheus đã bỏ `/api/v1/health` (Kubernetes gọi liên tục). Số này chậm hơn vì gồm cả lần đầu chưa có cache.
- `spark_kafka_lag` luôn bằng 0 dù đang nạp dồn, nên **không dùng làm bằng chứng là không có backlog**.
- Không so trực tiếp thời gian lô với báo cáo 16/12: cỡ lô, số executor và phiên bản pipeline khác nhau.

## Số liệu gốc

| Chỉ số | Nhãn | Giá trị |
|---|---|---|
| Giao dịch mới vào Silver | tổng | 72089.34 |
| Cảnh báo ghi ra | tổng | 96.286 |
| Lỗi lô Silver/Gold | tổng | 0 |
| Lô Silver/Gold p50 (s) | tổng | 90 |
| Lô Silver/Gold p95 (s) | tổng | 268.5 |
| Lô Spark p50 (s) | netflow_10m | 14.04 |
| Lô Spark p50 (s) | fast_alerts | 8.529 |
| Lô Spark p50 (s) | market | 4.194 |
| Lô Spark p50 (s) | bronze | 11.967 |
| Lô Spark p50 (s) | silver_gold | 120 |
| Lô Spark p95 (s) | fast_alerts | 14.639 |
| Lô Spark p95 (s) | market | 14.516 |
| Lô Spark p95 (s) | bronze | 25.221 |
| Lô Spark p95 (s) | silver_gold | 282 |
| Lô Spark p95 (s) | netflow_10m | 28.253 |
| Số lô Spark | fast_alerts | 69.369 |
| Số lô Spark | market | 54.29 |
| Số lô Spark | bronze | 40.216 |
| Số lô Spark | silver_gold | 6.032 |
| Số lô Spark | netflow_10m | 39.211 |
| Dòng Spark đã đọc | fast_alerts | 64236.518 |
| Dòng Spark đã đọc | market | 1733.27 |
| Dòng Spark đã đọc | bronze | 65115.878 |
| Dòng Spark đã đọc | silver_gold | 73298.025 |
| Dòng Spark đã đọc | netflow_10m | 65115.878 |
| Tốc độ Spark cao nhất (dòng/s) | fast_alerts | 167.5 |
| Tốc độ Spark cao nhất (dòng/s) | market | 264.833 |
| Tốc độ Spark cao nhất (dòng/s) | bronze | 325.408 |
| Tốc độ Spark cao nhất (dòng/s) | silver_gold | 132.376 |
| Tốc độ Spark cao nhất (dòng/s) | netflow_10m | 251.285 |
| Lag Kafka cao nhất (Spark) | fast_alerts | 0 |
| Lag Kafka cao nhất (Spark) | market | 0 |
| Lag Kafka cao nhất (Spark) | bronze | 0 |
| Lag Kafka cao nhất (Spark) | netflow_10m | 0 |
| API p50 (s) | tổng | 0.224 |
| API p95 (s) | tổng | 0.757 |
| Số request API | tổng | 244.276 |
| Số broker Kafka | tổng | 3 |
| Partition thiếu ISR | tổng | 0 |
| Target Prometheus UP | tổng | 65 |

| Chuỗi | Nhãn | Trung bình | Cao nhất |
|---|---|---|---|
| poller_records_per_s | rejected | 0.00 | 0.00 |
| poller_records_per_s | valid | 20.66 | 107.11 |
| kafka_messages_per_s | alerts.discord.dlq.v1 | 0.00 | 0.00 |
| kafka_messages_per_s | alerts.v1 | 0.03 | 0.26 |
| kafka_messages_per_s | audit.v1 | 0.00 | 0.00 |
| kafka_messages_per_s | infra.drill.eo.v1 | 0.00 | 0.00 |
| kafka_messages_per_s | infra.drill.v1 | 0.00 | 0.00 |
| kafka_messages_per_s | infra.smoke.v1 | 0.00 | 0.01 |
| kafka_messages_per_s | market.v1 | 0.26 | 0.36 |
| kafka_messages_per_s | transfers.v1 | 20.40 | 107.13 |
| kafka_messages_per_s | transfers.v1.dlq | 0.00 | 0.00 |
| spark_rows_per_s | bronze | 85.54 | 325.41 |
| spark_rows_per_s | fast_alerts | 19.68 | 167.50 |
| spark_rows_per_s | market | 9.21 | 264.83 |
| spark_rows_per_s | netflow_10m | 23.40 | 251.28 |
| spark_rows_per_s | silver_gold | 107.59 | 132.38 |
| spark_input_rows_per_s | bronze | 20.14 | 143.26 |
| spark_input_rows_per_s | fast_alerts | 19.79 | 117.17 |
| spark_input_rows_per_s | market | 0.55 | 0.61 |
| spark_input_rows_per_s | netflow_10m | 21.58 | 163.36 |
| spark_input_rows_per_s | silver_gold | 24.78 | 233.26 |
| spark_kafka_lag | bronze | 0.00 | 0.00 |
| spark_kafka_lag | fast_alerts | 0.00 | 0.00 |
| spark_kafka_lag | market | 0.00 | 0.00 |
| spark_kafka_lag | netflow_10m | 0.00 | 0.00 |
| spark_batch_p50_s | bronze | 12.45 | 24.21 |
| spark_batch_p50_s | fast_alerts | 9.88 | 22.50 |
| spark_batch_p50_s | market | 6.62 | 45.00 |
| spark_batch_p50_s | netflow_10m | 15.85 | 24.21 |
| spark_batch_p50_s | silver_gold | 147.62 | 210.00 |
| spark_batch_p95_s | bronze | 32.95 | 103.86 |
| spark_batch_p95_s | fast_alerts | 17.71 | 29.25 |
| spark_batch_p95_s | market | 12.72 | 58.50 |
| spark_batch_p95_s | netflow_10m | 35.09 | 103.86 |
| spark_batch_p95_s | silver_gold | 231.45 | 291.00 |
| api_p95_s | tổng | 0.82 | 1.92 |
| node_cpu_pct | 192.168.10.48:9100 | 25.96 | 89.81 |
| node_cpu_pct | 192.168.11.122:9100 | 39.25 | 85.56 |
| node_cpu_pct | 192.168.37.112:9100 | 35.92 | 82.13 |
| node_cpu_pct | 192.168.59.185:9100 | 72.46 | 93.44 |
| node_cpu_pct | 192.168.73.2:9100 | 30.15 | 78.32 |
| node_cpu_pct | 192.168.92.123:9100 | 35.95 | 63.14 |
| node_cpu_pct | 192.168.94.2:9100 | 20.82 | 72.79 |
| node_ram_pct | 192.168.10.48:9100 | 69.15 | 78.48 |
| node_ram_pct | 192.168.11.122:9100 | 77.83 | 83.59 |
| node_ram_pct | 192.168.37.112:9100 | 67.91 | 77.21 |
| node_ram_pct | 192.168.59.185:9100 | 44.91 | 57.22 |
| node_ram_pct | 192.168.73.2:9100 | 45.55 | 61.35 |
| node_ram_pct | 192.168.92.123:9100 | 50.92 | 55.13 |
| node_ram_pct | 192.168.94.2:9100 | 14.87 | 46.65 |
| pod_cpu_cores | airflow-api-server-589bfb95f9-s9867 | 0.01 | 0.30 |
| pod_cpu_cores | airflow-create-user-ngnf2 | 0.09 | 0.11 |
| pod_cpu_cores | airflow-dag-processor-67d657d6dd-8mhsl | 0.19 | 0.24 |
| pod_cpu_cores | airflow-dag-processor-67d657d6dd-mhl59 | 0.73 | 0.83 |
| pod_cpu_cores | airflow-run-airflow-migrations-qdkrn | 0.04 | 0.04 |
| pod_cpu_cores | airflow-scheduler-7dc6cb999-2pxdl | 0.23 | 0.55 |
| pod_cpu_cores | airflow-smoke-spark-pi-20261221t102154-u38lvhy4-driver | 0.10 | 0.11 |
| pod_cpu_cores | airflow-smoke-spark-pi-20261221t104502-hwoo9p2n-driver | 0.08 | 0.11 |
| pod_cpu_cores | airflow-statsd-6d69b6d684-cslb2 | 0.00 | 0.01 |
| pod_cpu_cores | airflow-triggerer-7cddc7fdf9-65kgh | 0.07 | 0.21 |
| pod_cpu_cores | batch-analytics-20261221t013000-p9n1d85z-driver | 0.32 | 0.51 |
| pod_cpu_cores | batch-wallets-20261221t013000-bephvrkg-driver | 0.28 | 0.42 |
| pod_cpu_cores | cassandra-0 | 0.36 | 0.57 |
| pod_cpu_cores | cassandra-1 | 0.36 | 0.56 |
| pod_cpu_cores | cassandra-2 | 0.37 | 0.67 |
| pod_cpu_cores | cassandra-schema-v4mv7 | 0.04 | 0.05 |
| pod_cpu_cores | discord-notifier-58bdb88fbd-7sfwl | 0.00 | 0.01 |
| pod_cpu_cores | hive-metastore-7cf6bf565-27hrc | 0.01 | 0.28 |
| pod_cpu_cores | hive-metastore-7cf6bf565-nblks | 0.01 | 0.34 |
| pod_cpu_cores | hive-metastore-schema-hlqfn | 0.09 | 0.09 |
| pod_cpu_cores | infra-smoke-1797848207-driver | 0.26 | 0.43 |
| pod_cpu_cores | infra-smoke-1797849763-driver | 0.22 | 0.33 |
| pod_cpu_cores | infra-smoke-1797850146-driver | 0.23 | 0.36 |
| pod_cpu_cores | infra-smoke-1797850304-driver | 0.27 | 0.45 |
| pod_cpu_cores | infra-smoke-1797850583-driver | 0.27 | 0.45 |
| pod_cpu_cores | infra-smoke-3693bea29838733b-exec-1 | 0.20 | 0.29 |
| pod_cpu_cores | infra-smoke-57f98aa29832acf0-exec-1 | 0.21 | 0.32 |
| pod_cpu_cores | infra-smoke-966c1ca2983adbde-exec-1 | 0.36 | 0.60 |
| pod_cpu_cores | infra-smoke-99f3f9a2983f2640-exec-1 | 0.39 | 0.59 |
| pod_cpu_cores | infra-smoke-aa810aa2981b0e7b-exec-1 | 0.35 | 0.54 |
| pod_cpu_cores | infra-smoke-spark-pi-spark-pi-5a7nkm87 | 0.07 | 0.13 |
| pod_cpu_cores | infra-smoke-spark-pi-spark-pi-slo1sx5q | 0.08 | 0.13 |
| pod_cpu_cores | kafka-controller-0 | 0.07 | 0.21 |
| pod_cpu_cores | kafka-controller-1 | 0.06 | 0.25 |
| pod_cpu_cores | kafka-controller-2 | 0.06 | 0.22 |
| pod_cpu_cores | kafka-topics-init-fccpb | 0.14 | 0.21 |
| pod_cpu_cores | market-poller-798776bc59-87g96 | 0.00 | 0.01 |
| pod_cpu_cores | metrics-api-585f86d956-bnqz9 | 0.00 | 0.03 |
| pod_cpu_cores | metrics-api-585f86d956-cq24v | 0.00 | 0.02 |
| pod_cpu_cores | metrics-api-585f86d956-hg24m | 0.00 | 0.02 |
| pod_cpu_cores | minio-0 | 0.05 | 0.17 |
| pod_cpu_cores | minio-1 | 0.04 | 0.19 |
| pod_cpu_cores | minio-2 | 0.04 | 0.17 |
| pod_cpu_cores | minio-3 | 0.05 | 0.21 |
| pod_cpu_cores | minio-console-ccf99ddc4-96lgc | 0.00 | 0.00 |
| pod_cpu_cores | poller-0 | 0.01 | 0.04 |
| pod_cpu_cores | poller-1 | 0.02 | 0.05 |
| pod_cpu_cores | postgresql-0 | 0.06 | 0.08 |
| pod_cpu_cores | redis-node-0 | 0.04 | 0.04 |
| pod_cpu_cores | redis-node-1 | 0.03 | 0.04 |
| pod_cpu_cores | redis-node-2 | 0.03 | 0.04 |
| pod_cpu_cores | simulator-5c786f485c-7vkvq | 0.01 | 0.05 |
| pod_cpu_cores | smart-money-alert-relay-b8a0eca298115560-exec-1 | 0.00 | 0.06 |
| pod_cpu_cores | smart-money-alert-relay-driver | 0.01 | 0.13 |
| pod_cpu_cores | smart-money-analytics-2eee07a2982b5e16-exec-1 | 0.36 | 0.49 |
| pod_cpu_cores | smart-money-analytics-2eee07a2982b5e16-exec-2 | 0.36 | 0.56 |
| pod_cpu_cores | smart-money-daily-analytics-da49zwf2 | 0.07 | 0.15 |
| pod_cpu_cores | smart-money-daily-gold-wallets-iv67ifbp | 0.05 | 0.12 |
| pod_cpu_cores | smart-money-pipeline-abd687a29811715a-exec-1 | 0.11 | 0.69 |
| pod_cpu_cores | smart-money-pipeline-abd687a29811715a-exec-2 | 0.12 | 0.78 |
| pod_cpu_cores | smart-money-pipeline-abd687a29811715a-exec-3 | 0.12 | 0.67 |
| pod_cpu_cores | smart-money-stream-driver | 0.12 | 0.58 |
| pod_cpu_cores | smart-money-wallets-8e7773a2982605ce-exec-1 | 0.33 | 0.58 |
| pod_cpu_cores | smart-money-wallets-8e7773a2982605ce-exec-2 | 0.36 | 0.63 |
| pod_cpu_cores | spark-pi-3c5c0aa298350f4e-exec-1 | 0.04 | 0.06 |
| pod_cpu_cores | spark-pi-e20e39a2982012aa-exec-1 | 0.05 | 0.07 |
| pod_ram_mib | airflow-api-server-589bfb95f9-s9867 | 277.58 | 287.32 |
| pod_ram_mib | airflow-create-user-ngnf2 | 126.77 | 126.77 |
| pod_ram_mib | airflow-dag-processor-67d657d6dd-8mhsl | 8.59 | 9.10 |
| pod_ram_mib | airflow-dag-processor-67d657d6dd-mhl59 | 385.67 | 488.98 |
| pod_ram_mib | airflow-run-airflow-migrations-qdkrn | 0.34 | 0.34 |
| pod_ram_mib | airflow-scheduler-7dc6cb999-2pxdl | 583.42 | 881.77 |
| pod_ram_mib | airflow-smoke-spark-pi-20261221t102154-u38lvhy4-driver | 235.27 | 245.17 |
| pod_ram_mib | airflow-smoke-spark-pi-20261221t104502-hwoo9p2n-driver | 230.08 | 246.26 |
| pod_ram_mib | airflow-statsd-6d69b6d684-cslb2 | 10.41 | 12.40 |
| pod_ram_mib | airflow-triggerer-7cddc7fdf9-65kgh | 286.67 | 370.54 |
| pod_ram_mib | batch-analytics-20261221t013000-p9n1d85z-driver | 684.89 | 888.36 |
| pod_ram_mib | batch-wallets-20261221t013000-bephvrkg-driver | 686.37 | 851.23 |
| pod_ram_mib | cassandra-0 | 1732.03 | 1825.61 |
| pod_ram_mib | cassandra-1 | 1715.90 | 1805.39 |
| pod_ram_mib | cassandra-2 | 1706.30 | 1799.61 |
| pod_ram_mib | cassandra-schema-v4mv7 | 11.26 | 27.04 |
| pod_ram_mib | discord-notifier-58bdb88fbd-7sfwl | 39.18 | 40.19 |
| pod_ram_mib | hive-metastore-7cf6bf565-27hrc | 237.22 | 264.38 |
| pod_ram_mib | hive-metastore-7cf6bf565-nblks | 189.05 | 206.69 |
| pod_ram_mib | hive-metastore-schema-hlqfn | 4.76 | 4.76 |
| pod_ram_mib | infra-smoke-1797848207-driver | 602.77 | 769.73 |
| pod_ram_mib | infra-smoke-1797849763-driver | 471.14 | 579.26 |
| pod_ram_mib | infra-smoke-1797850146-driver | 370.84 | 608.07 |
| pod_ram_mib | infra-smoke-1797850304-driver | 555.82 | 766.19 |
| pod_ram_mib | infra-smoke-1797850583-driver | 625.56 | 760.60 |
| pod_ram_mib | infra-smoke-3693bea29838733b-exec-1 | 406.42 | 570.27 |
| pod_ram_mib | infra-smoke-57f98aa29832acf0-exec-1 | 389.36 | 544.11 |
| pod_ram_mib | infra-smoke-966c1ca2983adbde-exec-1 | 658.17 | 890.07 |
| pod_ram_mib | infra-smoke-99f3f9a2983f2640-exec-1 | 620.11 | 927.98 |
| pod_ram_mib | infra-smoke-aa810aa2981b0e7b-exec-1 | 679.52 | 921.97 |
| pod_ram_mib | infra-smoke-spark-pi-spark-pi-5a7nkm87 | 374.81 | 397.67 |
| pod_ram_mib | infra-smoke-spark-pi-spark-pi-slo1sx5q | 367.00 | 367.15 |
| pod_ram_mib | kafka-controller-0 | 682.92 | 778.68 |
| pod_ram_mib | kafka-controller-1 | 769.91 | 1024.02 |
| pod_ram_mib | kafka-controller-2 | 820.77 | 1085.74 |
| pod_ram_mib | kafka-topics-init-fccpb | 54.27 | 96.79 |
| pod_ram_mib | market-poller-798776bc59-87g96 | 30.68 | 30.95 |
| pod_ram_mib | metrics-api-585f86d956-bnqz9 | 64.51 | 69.34 |
| pod_ram_mib | metrics-api-585f86d956-cq24v | 66.19 | 67.53 |
| pod_ram_mib | metrics-api-585f86d956-hg24m | 64.94 | 68.09 |
| pod_ram_mib | minio-0 | 455.21 | 595.87 |
| pod_ram_mib | minio-1 | 405.50 | 525.29 |
| pod_ram_mib | minio-2 | 396.05 | 546.39 |
| pod_ram_mib | minio-3 | 405.85 | 555.64 |
| pod_ram_mib | minio-console-ccf99ddc4-96lgc | 12.36 | 12.79 |
| pod_ram_mib | poller-0 | 58.13 | 58.66 |
| pod_ram_mib | poller-1 | 59.15 | 59.67 |
| pod_ram_mib | postgresql-0 | 146.18 | 157.15 |
| pod_ram_mib | redis-node-0 | 19.36 | 24.48 |
| pod_ram_mib | redis-node-1 | 18.91 | 22.31 |
| pod_ram_mib | redis-node-2 | 18.78 | 24.20 |
| pod_ram_mib | simulator-5c786f485c-7vkvq | 43.15 | 43.71 |
| pod_ram_mib | smart-money-alert-relay-b8a0eca298115560-exec-1 | 247.02 | 253.27 |
| pod_ram_mib | smart-money-alert-relay-driver | 373.39 | 380.12 |
| pod_ram_mib | smart-money-analytics-2eee07a2982b5e16-exec-1 | 1040.09 | 1609.54 |
| pod_ram_mib | smart-money-analytics-2eee07a2982b5e16-exec-2 | 1017.14 | 1544.93 |
| pod_ram_mib | smart-money-daily-analytics-da49zwf2 | 373.06 | 373.30 |
| pod_ram_mib | smart-money-daily-gold-wallets-iv67ifbp | 322.44 | 351.75 |
| pod_ram_mib | smart-money-pipeline-abd687a29811715a-exec-1 | 2455.55 | 2623.69 |
| pod_ram_mib | smart-money-pipeline-abd687a29811715a-exec-2 | 2432.92 | 2684.61 |
| pod_ram_mib | smart-money-pipeline-abd687a29811715a-exec-3 | 2413.19 | 2620.87 |
| pod_ram_mib | smart-money-stream-driver | 1203.66 | 1281.56 |
| pod_ram_mib | smart-money-wallets-8e7773a2982605ce-exec-1 | 1047.27 | 1422.10 |
| pod_ram_mib | smart-money-wallets-8e7773a2982605ce-exec-2 | 1042.26 | 1452.75 |
| pod_ram_mib | spark-pi-3c5c0aa298350f4e-exec-1 | 122.33 | 242.89 |
| pod_ram_mib | spark-pi-e20e39a2982012aa-exec-1 | 135.22 | 269.77 |
