# Kết quả diễn tập lỗi

| Thời điểm | Môi trường | Drill | Kết quả | RTO (s) | Ghi chú |
|---|---|---|---|---|---|
| 2026-10-21 15:05 | staging | 01-kafka-broker-kill | PASS | 39 | leader partition 0 chuyển khỏi broker 1 sau 5s;kafka-controller-1 Ready lại sau 36s;ISR đủ 3 cho mọi partition sau 39s;producer báo gửi 30000 bản ghi, lỗi log=10 · offset tăng 30000 |
| 2026-10-21 15:06 | staging | 02-kafka-quorum-loss | PASS | 40 | ghi bị TỪ CHỐI khi chỉ còn 1/3 broker (đúng hành vi CP);kafka-controller-1 Ready sau 37s;kafka-controller-2 Ready sau 37s;ghi lại được (acks=all) sau 40s |
| 2026-10-21 15:08 | staging | 08-node-failure (chỉ tầng Kafka, chạy tay) | PASS | 103 | docker stop node smart-money-worker (zone-a, chứa kafka-controller-0); ghi acks=all 20000/20000 trong lúc mất node, offset +20000; ISR {1,2} ≥ min.insync 2; MinIO/Cassandra/Redis không cài nên chưa kiểm |
