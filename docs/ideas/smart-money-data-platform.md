# Smart Money Data Platform

> One-pager chốt hướng project (phiên bản hợp nhất sau ideation). Thay thế bản "Smart Money Flow Lab" trước đây.

## Problem Statement

> **Làm thế nào để một nhóm 4 người xây trong 10 tuần một nền tảng dữ liệu streaming end-to-end trên domain giám sát dòng tiền on-chain (Smart Money Tracking)** — ingest đa nguồn → Kafka → Spark Structured Streaming → Delta Lakehouse → Spark batch → serving → observability, vận hành trên Kubernetes — **đáp ứng đủ 11 yêu cầu kiến trúc cố định của môn học**, với dữ liệu thật được thu thập trước và replay giả lập làm nguồn "live".

Thành công = chấm theo rubric 11 mục: mỗi mục có artifact thật (code, config, dashboard, drill, runbook) chứng minh; demo kill-pod & restore & HPA chạy được trực tiếp.

## Recommended Direction

Project tách thành **hai bài con với biên giới Kafka là rào cản duy nhất**:

1. **Bài 1 — Data Simulator** (thân giả lập blockchain): scrape/backfill dữ liệu lịch sử từ nguồn free (Etherscan REST, RPC provider) theo seed list ví đã gán nhãn từ `eth-labels`, lưu vào bronze store; **Replay Service** đọc bronze theo event-time và phát vào Kafka topic `transfers` ở tốc độ điều khiển được (1x/10x/100x). Vì không thể pull liên tục từ API có phí, dữ liệu thu thập trước rồi **giả lập là nguồn dữ liệu thực tế** cho toàn bộ hệ thống phía sau.
2. **Bài 2 — Platform** (hệ thống được chấm điểm): tiêu thụ topic `transfers` như nguồn dữ liệu duy nhất, **cấm biết nguồn phía sau Kafka là gì**. Gồm Spark Structured Streaming (alert + NetFlow, exactly-once qua checkpoint + idempotent sink), Delta Lakehouse (bronze/silver/gold trên MinIO), Spark batch (validation + alpha analysis + tuning), Postgres + Streamlit serving, toàn bộ vận hành trên K8s (kind/k3d) với kube-prometheus-stack + Loki + Grafana, HPA, RBAC/Secrets/audit log, backup/DR drill.

Hai bài chạy song song nhờ **hợp đồng biên giới** (schema `Transfer v1` + interface `IngestSource`): thành viên B/C/D phát triển ngay từ ngày 1 trên **synthetic source** (kịch bản có đáp án biết trước), không chờ data thật. Spark ở cả tầng stream (Structured Streaming) và batch (PySpark) — đúng tinh thần môn học.

Kỷ luật: **infra freeze sau tuần 2** — pin mọi version từ tuần 1, không nâng cấp gì giữa chừng.

## Key Assumptions to Validate

- [ ] RAM máy dev ≥ 16GB (khuyến nghị 24–32GB) đủ chạy kind + Kafka + MinIO + Postgres + Spark + monitoring stack — *kiểm chứng tuần 1*
- [ ] Backfill 8–12 tuần lịch sử cho ~100–300 ví seed nằm trong free tier Etherscan (5 req/s) — *đếm call thực tế tuần 1*
- [ ] Exactly-once drill qua được kill pod giữa chừng, không mất không trùng — *thiết kế checkpoint từ tuần 2–3, không để cuối*
- [ ] Seed list từ eth-labels cho đủ sự kiện FUND_MM→CEX ≥ $1M để demo có nội dung — *đếm sự kiện trên data backfill tuần 2*

## MVP Scope

**Bài 1:** scraper (2 nguồn thật + synthetic) → bronze → replay service → Kafka, kèm quality gate + DLQ.
**Bài 2:** stream jobs (Alert + NetFlow) với exactly-once · Delta medallion · Spark batch + benchmark tuning · Postgres + Streamlit · kube-prometheus-stack + Loki · HPA + load test · RBAC/Secrets/audit · backup/restore drill · docs + demo video.

## Not Doing (and Why)

- **Multi-chain** — một chain (Ethereum) đủ cho mọi rubric; thêm chain chỉ tốn thời gian mapping nhãn.
- **K8s multi-node HA thật** — single-node kind; HA thể hiện ở config (replication factor, probes); phóng đại hạ tầng không tăng điểm.
- **Behavioral whale discovery / wallet clustering tự động** — bài toán dữ liệu sâu, không nằm trong 11 mục.
- **ML/AI trên tín hiệu** — chưa có baseline hit-rate thì là bắt nhiễu bằng nhiễu.
- **API dữ liệu trả phí** — bài 1 tồn tại chính vì ràng buộc này.
- **Nâng cấp framework/version giữa chừng** — freeze là kỷ luật bảo vệ timeline 10 tuần.

## Open Questions

- Rubric "multiple diverse sources" có tính synthetic generator là một nguồn không? Nếu không → cộng 1 API thương mại free (+2 ngày).
- Chấm bằng repo + video hay demo trực tiếp?
- Tiêu chí "tín hiệu đủ giá trị" cho alpha analysis — quyết định khi đã có bảng hit-rate thực tế.
