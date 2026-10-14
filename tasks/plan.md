# Implementation Plan — Smart Money Data Platform

> Đội hình 4 người (A, B, C, D) · 10 tuần · Python · K8s bắt buộc (áp dụng cho Bài 2) · Spark bắt buộc.
> Task list chạy hàng ngày: `tasks/todo.md`. Thiết kế: `docs/design/architecture.md` + `docs/design/boundary-contract.md`.
>
> **🔶 Cập nhật 2026-10-14 — Refactor đường nóng / đường lake (✅ ĐÃ DUYỆT 2026-10-14 — contract v3 + AD9/AD10; đã cập nhật `docs/design/architecture.md` §2–§4, §10 + `docs/design/boundary-contract.md` v3.0).** Lý do: review luồng dữ liệu sau CP1 cho thấy (1) alert đang ra từ batch sau silver/gold → không đạt yêu cầu alert < 60s; (2) poller kéo theo từng ví → thời gian 1 lượt tăng tuyến tính theo số ví × rate limit; (3) label registry = 50 ví seed → trên data thật **0 giao dịch FUND_MM → CEX trực tiếp** (stablecoin ≥$1M: 3,656 FUND_MM → ví không nhãn; 335 giao dịch ~$948M chuyển tiếp vào CEX trong 24h). Nghiệp vụ 3 bài toán (`BUSINESS.md`) **giữ nguyên** — chỉ đổi luồng dữ liệu. Các mục đánh dấu 🔶 bên dưới là phần thay đổi; AD9/AD10 mới; task mới T3.0, T3.0b, T3.3a–d, T3.7, T4.5.
>
> **🔷 Cập nhật 2026-10-14 (2) — K8s dời về phase cuối.** Chốt luồng dữ liệu đúng trên môi trường local (docker compose + ứng dụng chạy trên host — `docs/design/local-run.md`) **trước**, đóng gói lên K8s ở **Phase 4 (tuần 7–8)**. Đã gỡ khỏi repo: `infra/k8s/`, `infra/helm/`, `scripts/cluster-*`, `docs/design/infra-ram.md` — khôi phục từ commit **`9dffb0f`** (pipeline CP1 đã chạy được trên kind). Giữ lại: `platform/Dockerfile*` + CI build image (đóng gói, dùng lại ở Phase 4). ~~Observability local: Prometheus + Grafana + kafka-exporter trong compose~~ → **🔷 (3) observability dời về cuối cùng, sau K8s (T4.8)**: thứ tự tích hợp = **luồng dữ liệu (local) → K8s → observability**. Gỡ `infra/prometheus`, `infra/grafana` + 3 service compose (khôi phục từ commit `35ab93e`); code đo đạc trong ứng dụng (poller `/metrics`, mốc thời gian T3.7) **giữ nguyên** — T4.8 chỉ gắn hạ tầng scrape/hiển thị. Trước T4.8 quan sát bằng log, Spark UI, `curl /metrics`, script tính p50/p95. Các mục đánh dấu 🔷 là phần thay đổi do dời K8s/observability; T3.5/T3.6 chuyển sang Phase 4; task mới T4.0a/b, T4.8.

## Overview

Xây nền tảng dữ liệu streaming end-to-end trên domain Smart Money Tracking đáp ứng 11 yêu cầu rubric của môn học. Project tách 2 bài con: **Bài 1 Data Simulator** (scrape lịch sử + replay giả lập nguồn live, owner A) và **Bài 2 Platform** (owner B/C/D; 🔷 chạy local trên docker compose tới Phase 4, sau đó lên K8s). Hai bài chỉ tiếp xúc nhau qua **Data API** (HTTP) theo hợp đồng biên giới `boundary-contract.md`.

🔶 Bài 2 tách **hai đường chạy song song từ Kafka** (AD9):

- **Đường nóng (provisional, mục tiêu p95 ≤ 20–30s):** Data API → poller (chỉ ghi Kafka) → Kafka `transfers.v1` → Spark Structured Streaming (Alert + NetFlow) → Postgres + topic `alerts.v1` → dispatcher → Streamlit/Telegram.
- **Đường lake/batch (final):** Kafka → consumer ghi **bronze** → job làm sạch **suy ra silver từ bronze** → Spark batch (đối soát, label registry, baseline) → **gold** Delta + MERGE `final` vào Postgres. Stream **không** ghi gold. Batch **nuôi stream** bằng bảng tham chiếu (nhãn deposit address + baseline z-score) broadcast vào stream (AD10) — không nằm trên đường nóng.
- **Bài toán 3 (alpha)** giữ nguyên trong nghiệp vụ, **làm sau khi bài 1 và 2 xong** (Phase 4: T4.6 thu chuỗi giá, T4.7 alpha + sweep + phản hồi ngưỡng). Sơ đồ đầy đủ: `docs/design/architecture.md` §3.

## Architecture Decisions

- **AD1 — Tách 2 bài con, biên giới Data API v1:** Bài 1 = mock data-source server (HTTP tự định nghĩa) + backfill; Bài 2 poll API như một nguồn ngoài thật (retry/circuit breaker đúng nghĩa production). Bài 2 cấm biết phía sau API là mock hay Etherscan thật. Cho phép A–D chạy song song; B/C/D phát triển ngay trên synthetic seed.
  - 🔶 *✅ Duyệt 2026-10-14 (cả 4 owner):* **Data API v3** — `GET /v3/transfers` theo **khoảng block** (mọi địa chỉ, 1 lần gọi/khoảng; tương đương `eth_getLogs`/`newHeads`), cursor khóa tổng `(block_number, log_index, tx_hash)` + `complete_through_block`, loop có replay epoch, `block_time` đơn điệu. `/v1/*` giữ dạng deprecated tới khi T3.0b verified rồi gỡ ở v3.1. Spec: `boundary-contract.md` v3.0. Task: T3.0.
- **AD2 — Spark Structured Streaming (không engine tự viết):** đúng yêu cầu môn học; exactly-once = checkpoint + foreachBatch idempotent sink.
  - 🔶 *Duyệt 2026-10-14:* job alert/netflow **đọc thẳng Kafka**, không đọc silver; sink đường nóng = Postgres (upsert theo `alert_id`) + topic `alerts.v1`. ~~ghi Delta gold song song~~ → **stream không ghi gold** (gold = `final` do batch). Silver **suy ra từ bronze** (job làm sạch đọc bronze bằng Delta source — T3.0b), không đọc Kafka.
- **AD3 — Delta Lake trên MinIO:** time travel = versioning (rubric #1/#11), medallion architecture, partition + compression (rubric #4).
- **AD4 — K8s kind/k3d single-node + Helm:** bắt buộc theo môn học; áp dụng cho **Bài 2** (bao gồm poller ingestion); stateful qua Bitnami charts, app qua Deployment; HPA thật cho rubric #8. **Bài 1 chạy hoàn toàn ngoài cluster, không Docker** — backfill CLI + mock Data API server (uvicorn) trên host; poller trỏ `API_BASE_URL` về host qua `host.k3d.internal`/CoreDNS (chốt T2.1).
  - 🔷 *Cập nhật 2026-10-14:* K8s **vẫn bắt buộc** nhưng dời về **Phase 4 (tuần 7–8, task T4.0)**. Tuần 4–6 chạy Bài 2 trên docker compose (Kafka/MinIO/Postgres), ứng dụng chạy trên host; observability sau K8s (T4.8) — để chứng minh luồng dữ liệu đúng tách biệt với hạ tầng. Manifest CP1 khôi phục từ commit `9dffb0f` rồi cập nhật theo kiến trúc AD9 (consumer bronze, `alerts.v1`, dispatcher). Rubric #8 (HPA), #10 (RBAC/Secrets), #11 (drill K8s) lấy bằng chứng ở Phase 4.
- **AD5 — Token whitelist v1:** ETH/USDT/USDC/WBTC — để `value_usd` có lịch sử giá sâu (CoinGecko/CryptoCompare free).
- **AD6 — Infra freeze sau tuần 2:** pin version mọi thứ tuần 1; sau đó chỉ viết artifact.
- **AD7 — Scaling model (chốt 30/09, sau review):** HPA/KEDA chỉ cho tầng stateless (poller; tín hiệu CPU + Kafka lag). Job streaming stateful **cấm HPA theo replica** (một query = một checkpoint) — scale bằng Spark native: `SparkApplication` (spark-operator, cluster mode) + dynamic allocation (`shuffleTracking.enabled`, min 1/max 3 executors) + graceful decommission (state store được migrate trước khi thu hồi executor). Trần parallelism = 12 partition `transfers.v1` + produce `key=address` (chốt trước lần chạy production đầu). `maxOffsetsPerTrigger` = backpressure; lag = tín hiệu scale chung.
  - 🔶 *Duyệt 2026-10-14 (áp dụng ở Phase 4 — K8s):* poller theo block giữ **1 con trỏ block** → không còn nhân bản tự nhiên. Đối tượng HPA/KEDA chuyển sang **consumer ghi bronze** (stateless, Kafka consumer group, trần 12 replica = 12 partition, tín hiệu = consumer lag); poller giữ 1 replica (hoặc chia dải block nếu cần). Key Kafka không còn bắt buộc `address` (mỗi transfer chỉ fetch 1 lần) → cân nhắc `from_address`; **12 partition giữ nguyên** (đã có checkpoint).
- **AD8 — Gold modeling (chốt 13/10, trước T2.4):** chi tiết bảng/cột tại `docs/design/gold.md`. Ba quyết định: (1) netflow **tách 2 bảng** — `g_netflow` (entity × window, tổng USD) + `g_netflow_by_token` (entity × token × window), không dùng row rollup `token_symbol='ALL'`; (2) severity hybrid: `CRITICAL = (value_usd ≥ 5,000,000) ∨ (z_score ≥ 3)`, `HIGH` = còn lại qua rule ≥$1M, ngưỡng trong `config/gold.yaml`; (3) alert bị loại **không lưu bảng** — chỉ metric có label lý do (`alerts_suppressed_total{reason=...}`) + log; silver là audit trail, tái lập được.
  - 🔶 *Duyệt 2026-10-14 — vòng đời tín hiệu:* `provisional` (stream) → `final` (batch) → hoặc `retracted` (batch kết luận không còn là alert: label đổi, giá sửa, dữ liệu trễ). MERGE **cấm hạ cấp** `final → provisional` (stream ghi sau batch không được đè). Reliability % = tỉ lệ provisional giữ nguyên khi thành final (mẫu số gồm cả retracted).
- 🔶 **AD9 — Tách đường nóng / đường lake (duyệt 2026-10-14):** alert + netflow provisional đi Kafka → stream → Postgres/`alerts.v1` → dispatcher; lakehouse (bronze/silver/gold) và batch chạy **song song**, không bao giờ nằm trên đường cảnh báo. Ingest theo block (AD1 v3); poller chỉ ghi Kafka, bronze/raw zone do consumer riêng ghi. Ngân sách độ trễ: poll ≤5s · Kafka <1s · stream ≤5s · sink ≤2s · UI ≤5s → p95 ≈ 15–20s; đo theo từng chặng bằng mốc thời gian trong Kafka header + Prometheus histogram (không lưu cột wall-clock vào gold — giữ determinism AD8). Không thêm hệ thống hạ tầng mới → **không phá AD6**.
- 🔶 **AD10 — Label registry tách khỏi seed list; batch nuôi stream (duyệt 2026-10-14):** seed list (ví cần poll) ≠ label registry (từ điển nhãn). Registry = toàn bộ ví CEX/FUND trong eth-labels + **deposit address suy ra bởi batch** (ví nhận từ bên ngoài rồi chuyển tiếp vào hot wallet CEX ≥ N lần — đúng định nghĩa CEX "Hot/Deposit Wallets" ở `BUSINESS.md` §2.1), lưu Delta **SCD2** (`label_version`, `valid_from/valid_to`, `confidence`). Batch còn tính **baseline z-score** (median/MAD per entity × giờ-trong-ngày, WS4). Stream nạp lại 2 bảng này định kỳ (10–15 phút hoặc khi version Delta đổi) và broadcast join; batch chết → stream dùng bản gần nhất.

## Task List

> Size: S ≤2 file · M 3–5 file · L >5 file (phải tách). Mỗi task có owner, acceptance criteria (AC), verification.

### Phase 1 — Nền tảng chung (Tuần 1)

- [x] **T1.1 (All, S): Repo bootstrap.** Python 3.12 monorepo 2 module — `simulator/` (Bài 1, owner A) và `platform/` (Bài 2, owner B/C/D), build 2 image riêng; dùng chung `contracts/` + `config/` + `tests/fixtures/`; `infra/` (k8s + helm); pytest, ruff, pre-commit, docker-compose.dev.yml theo profiles.
  - AC: `pytest` chạy sạch từ repo mới clone; CI (GitHub Actions) xanh trên PR.
- [x] **T1.2 (All, S): Boundary contract + Transfer schema v1.** Chốt `boundary-contract.md` thành code: v1 = pydantic `Transfer`; **v2.0 = Data API tự định nghĩa do Bài 1 phục vụ** — Transfer chuyển thành schema nội bộ Bài 2 (`platform/src/smplatform/contracts/`), golden fixtures theo theo hai phía (transfer_v1 nội bộ + data_api_v1 qua biên giới).
  - AC: parse đúng fixture v1; message sai schema bị từ chối kèm lý do; mock server trả đúng shape data_api_v1. *Đây là task chặn mọi task khác.* ✅ verified: fixtures 4 valid + 12 invalid, `test_transfer_v1_valid/invalid.py` + `test_data_api_contract.py` xanh (py3.12, 2026-10-10).
- [x] **T1.3 (A, M): Seed list từ eth-labels.** Pull dataset `dawsbot/eth-labels` (chainId=1), chọn ~100–300 ví (quỹ/MM + CEX hot/deposit), mapping sơ bộ `FUND_MM|CEX|OTHER`, xuất `config/seed_addresses.yaml` (address, entity_name, entity_type, source_label).
  - AC: ≥100 ví có nhãn; mỗi CEX lớn (Binance/Coinbase/OKX/Bybit) ≥5 ví; sample tay 20 nhãn map đúng. ✅ verified: 170 ví (FUND_MM 78 · CEX 88 · OTHER 4; Binance 13/Coinbase 18/OKX 10/Bybit 8), `test_seed_addresses.py` assert trọn AC.
  - 🔶 *Rework (AD10):* seed list chỉ còn vai trò "ví cần poll"; label registry dựng riêng ở **T3.3a**. Seed YAML không đổi.
- [x] **T1.4 (D, M): Cluster + stateful services.** kind/k3d cluster, Helm install Kafka (Bitnami), MinIO, Postgres; namespace + resource quota; kiểm chứng RAM.
  - AC: pod tất cả services Ready; tạo topic `transfers.v1` + `transfers.v1.dlq` thành công; ghi RAM thực tế vào doc. ✅ verified: `docs/design/infra-ram.md` ĐẠT 2026-09-28 (~1.6 GiB idle, smoke produce/consume OK).
  - 🔷 *2026-10-14:* manifest/Helm/script cluster + `infra-ram.md` **gỡ khỏi repo** (K8s dời Phase 4) — khôi phục từ commit `9dffb0f` ở T4.0a. Tương đương local: `docker-compose.dev.yml` (Kafka 2 listener, `minio-init` tạo bucket, topic `alerts.v1`).
- [x] **T1.5 (B, M): Synthetic Generator v0.** 4 kịch bản: ① dump trực tiếp $5M ② chuyển nội bộ cùng quỹ ③ dump qua ví trung gian ④ inflow+outflow hỗn hợp; deterministic (seed), seed vào SQLite của simulator (Bài 1, theo AD1/AD4) + xuất expected outputs JSON qua `simulator.seeding.cli` (code: `simulator/src/simulator/seeding/`).
  - AC: cùng seed → cùng output; ② phải được đánh dấu "phải bị loại" trong expected. ✅ verified: `test_seeding.py` + `test_determinism.py` (12 test) xanh 2026-10-09.
  - 🔶 *Rework (T3.0):* `block_time = block_number × 12` cho ra **năm 1979** (block 26,181,892 → 314,182,704) trong khi data thật ~1.79e9 → mọi watermark stream sẽ bỏ event synthetic. Sửa `block_time` theo thời gian thực của vị trí block; thêm lịch sử chuyển tiếp cho ví trung gian để ③ thành alert được khi deposit address có nhãn (AD10); cân nhắc tách synthetic khỏi data thật (alpha không bị lẫn alert giả trên ví thật Jump/Binance).
- [x] **T1.6 (C, M): Bronze trên Delta/MinIO.** Schema bronze + write/read util (partition `date`), nạp sample synthetic — delta-rs (`deltalake`), Delta protocol chuẩn để Spark T2.3/T2.4 đọc cùng bảng; CLI `smplatform.ingest.bronze_cli` (code: `platform/src/smplatform/ingest/bronze.py`).
  - AC: đọc lại byte-identical; time travel đọc được phiên cũ. ✅ verified: `test_bronze.py` (5 test: roundtrip identical · time travel v0 · partition prune · append-only · CLI) xanh trên Python 3.12, 2026-10-10.

### Phase 2 — Dữ liệu chảy end-to-end (Tuần 2–3) → CP1

- [x] **T2.1 (A+B, L): Backfill + Ingestion.** (Bài 1) Backfill CLI scrape Etherscan thật → SQLite canonical (pace ≤5 req/s, retry/tenacity, resume — khung đã có). (Bài 2) Poller Deployment đọc Data API v1 → quality gate → raw zone + bronze → Kafka `transfers.v1` (produce `key=address`, topic **12 partition** theo AD7); join giá daily CoinGecko → `value_usd`.
  - AC (sửa 2026-10-13, Risk #2 resolution): **≥50 seed ví có data transfer trong window**; không violate rate limit (log pacing); resume không trùng; poller trong cluster với tới mock trên host được. *(AC cũ "≥90% × 170 ví ≥8 tuần" bãi bỏ — 70% seed v1 inactive trong window, % trên list chết vô nghĩa.)*
  - ✅ verified (2026-10-10 + 2026-10-13): code + test xanh (92/92 → simulator suite 55/55 sau khi đổi seed v2); backfill Etherscan V2: 88,574 + top-up **30,891 = 119,473 transfers**, window block 25,706,193 → 26,182,249 (~66 ngày); resume không trùng; pace 3 req/s (key limit 3/s); poller in-cluster → mock host OK qua `host.docker.internal`; Kafka 12 partitions; bronze + DLQ hoạt động — chi tiết + root cause gap cũ + walker/census mới: `docs/design/ingestion.md` §7.
  - 🔶 *Rework (T3.0b, AD9):* poller (Bài 2) đổi sang kéo **theo khoảng block** (Data API v3), watermark per-address → 1 con trỏ block; bỏ ghi raw zone + bronze khỏi poller (chuyển sang consumer riêng). Giữ nguyên gate, join giá, DLQ, metrics. Backfill (Bài 1) không đổi.
- [x] **T2.2 (A, M): Mock server + virtual clock.** Data API v1 (khung đã có: data plane `/v1/head` · `/v1/transfers`, control plane speed/seek/loop) + synthetic scenario seeding 4 kịch bản vào DB.
  - AC: 100x đạt ≥1.000 events/s qua HTTP; determinism (serve cùng window ở 1x và 100x → kết quả identical); thứ tự (block_number, log_index) tăng dần.
  - **Deadline cứng: cuối tuần 2.**
  - ✅ verified 2026-10-10: 55/55 test xanh (pytest py3.12). AC1: **49,942 events/s ≥ 1.000** (100x, full-range window 460k blocks, 170 addresses, 1,267 requests/12.6s qua HTTP thật — `simulator/scripts/loadtest_data_api.py`). AC2: `test_same_window_identical_at_1x_and_100x` + implicit-head variant (contract §4.3). AC3: test sort `(block_number, log_index)` đơn trang + đa trang (dedup đủ 18 key). Fix kiến trúc: 2 plane trước chạy 2 process = 2 clock độc lập (seek/speed qua :8001 không tác động :8000) → **`python -m simulator.server.run`**: 1 process 2 port dùng chung SimulatorState. Seed 4 kịch bản vào `simulator.db` (8 transfers, scenario ground truth: dump_direct · internal_transfer · dump_via_intermediary · mixed_flow).
  - 🔶 *Rework (T3.0):* thêm endpoint v3 theo khoảng block; loop có **dịch thời gian** mỗi vòng (cộng `block_time` theo epoch + salt `tx_hash`) — hiện loop phát lại event cũ nên silver dedup hết (CP1: ~1.6M produced → 161,914 rows) và stream coi là trễ → load test không sinh tải nghiệp vụ. Đổi ngữ nghĩa loop = đổi contract (§3.3 determinism) → nằm trong v3.
- [x] **T2.3 (B, M): Stream skeleton.** Spark Structured Streaming consumer (checkpoint trên MinIO), parse Transfer v1, ghi silver; test với SyntheticSource.
  - AC: kill -9 giữa chừng → restart từ checkpoint, không mất event.
  - ✅ verified 2026-10-13: code `platform/src/smplatform/stream/` (schema/source/silver/job) + pin pyspark 3.5.x/delta-spark 3.2.1 chốt tại `docs/design/versions.md` §4; 49/49 test platform xanh gồm: parse 16 golden fixtures (invalid → quarantine kèm reason), sink MERGE idempotent replay ×3, **kill -9 (taskkill /F /T) giữa chừng → restart từ checkpoint → 4/4 event đúng 1 lần, record hỏng vào quarantine** (`tests/test_stream_recovery.py`, subprocess thật + SyntheticSource file-stream, marker `spark_slow`); checkpoint local FS, sẵn sàng `s3a://` MinIO (tự gắn fs.s3a.* từ env, `s3://`→`s3a://`); silver đọc 2 chiều Spark ↔ delta-rs; chi tiết: `docs/design/streaming.md`.
  - 🔶 *AD9:* trở thành job **làm sạch** của đường lake, không còn nằm trên đường alert. *Rework (T3.0b):* đổi nguồn từ Kafka sang **bronze (Delta source, đọc tăng dần)** → medallion thật bronze → silver; giữ nguyên MERGE `dedup_key`, quarantine, checkpoint. Bronze đã có cột (không phải JSON payload) → bước parse đơn giản hơn.
- [x] **T2.4 (C, M): Silver → Gold.** Transform + bảng gold cho alert & netflow; GE validation suite cơ bản vào CI.
  - AC: gold có dữ liệu sau khi replay synthetic; GE bắt được fixture lỗi.
  - ✅ verified 2026-10-13: code `platform/src/smplatform/gold/` (schema/transform/batch/validation) theo **AD8** — chi tiết `docs/design/gold.md`, ngưỡng `config/gold.yaml`; replay synthetic 4 kịch bản khớp ground truth `expected_outputs.json` (① alert CRITICAL · ② same-entity bị loại thành metric · ④ netflow +1.5M/−1.2M đúng JSON; ③ multi-hop là WS5); GE 1.24 ephemeral context suite bắt severity lạ / dưới ngưỡng / nội bộ / netflow sai phép trừ; 60/60 test platform xanh (`test_gold_transform.py` 5 · `test_gold_validation.py` 6).
  - 🔶 *AD9:* batch T2.4 là **đường `final`/đối soát**, không phải đường phát alert; logic rule (`gold/transform.py`) tái dùng cho stream T3.1. *Rework nhỏ (T3.3c):* MERGE cấm hạ cấp `final → provisional`, thêm `retracted` (AD8 cập nhật).
- [x] **T2.5 (D, M): Observability skeleton + CI.** kube-prometheus-stack + Loki + Grafana; metrics cơ bản (ingest rate, consumer lag — bật **kafka-exporter/JMX**, hiện `metrics.jmx.enabled: false`); CI chạy pytest + GE.
  - AC: Grafana thấy metrics; CI red khi test fail.
  - ✅ verified 2026-10-13: poller expose `/metrics` (metrics.py — `sm_poller_*` + DLQ{reason}) + PodMonitor → scrape `up=1` · kube-prometheus-stack 92.3.0 + Loki 7.3.0 + kafka-exporter 4.0.0 (image danielqsj v1.9.0) ở ns `monitoring` riêng, values trim (chi tiết + pin: `docs/design/versions.md` §6, values: `infra/helm/values-*.yaml`, install idempotent trong `cluster-up.ps1` 8a–8c) · dashboard `sm-cp1` provisioned (grafana: port-forward svc/kps-grafana 3300:80) · CI pytest+GE có sẵn (lint pin ruff — T2.3a); AC "CI red khi test fail" đã đúng cơ chế từ T1.1
  - 🔶 *Bổ sung (T3.7):* metrics độ trễ theo từng chặng của đường nóng (API → poller → Kafka → stream → Postgres → UI).
  - 🔷 *2026-10-14:* kube-prometheus-stack/Loki/PodMonitor gỡ cùng K8s. ~~Local thay bằng compose profile `observability`~~ → **observability tích hợp cuối cùng, sau K8s (T4.8)**: values Helm + dashboard `sm-cp1` khôi phục từ `9dffb0f`/`35ab93e`. Code metrics poller (`metrics.py`, test) giữ nguyên, chỉ bật khi đặt `POLLER_METRICS_PORT`. CI pytest + GE không đổi.

> **Checkpoint 1 (cuối tuần 3):** mock server (seed synthetic + data backfill) chảy end-to-end: Data API v1 → poller Bài 2 (trên K8s) → Kafka → stream → silver/gold → MinIO/Postgres. Grafana thấy dòng chảy. Review cả team.
>
> **✅ 2026-10-14 — ĐẠT:** pipeline end-to-end trên K8s: mock (host, replay loop) → poller (Deployment, produced ~1.6M msgs) → stream Job trong cluster (spark image, checkpoint MinIO) → silver 161,914 rows → gold job Completed → `g_alerts` bắt 2 alert thật ($5M CRITICAL — khớp Risk #2) · Grafana `sm-cp1` thấy dòng chảy (số thật: produced counter, DLQ breakdown, offsets 12 partitions) · deferred nhỏ (không chặn CP): drain nốt backlog replay + gold re-run đối chứng synthetic live (ground truth đã verified T2.4). Chi tiết: `tasks/todo.md` CP1.

### Phase 3 — Luồng dữ liệu đúng + nghiệp vụ, chạy LOCAL (Tuần 4–6) → CP2

> 🔷 **Môi trường Phase 3 = local** (`docs/design/local-run.md`): docker compose (Kafka/MinIO/Postgres) + ứng dụng chạy trên host. Không task nào trong phase này phụ thuộc K8s **hay Prometheus/Grafana** — quan sát bằng log, Spark UI (:4040), `curl /metrics`, script.
>
> 🔶 **Đường găng CP2:** T3.0 → T3.0b → T3.1. Thứ tự tuần (🔷 D không còn việc K8s ở phase này):
> - **Tuần 4:** T3.0 (A) ‖ T3.3a (C) ‖ T3.7 (D)
> - **Tuần 5:** T3.0b → T3.1 (B) ‖ T3.3b (C) ‖ T4.5 dispatcher (D)
> - **Tuần 6:** T3.2 (B) ‖ T3.3c + T3.3d (C) ‖ T3.5a load test local (D) ‖ T3.4 (A)
>
> **Phương án lùi nếu kẹt:** giữ endpoint v1 + poller theo ví, làm T3.1 theo đường nóng trước (đọc Kafka trực tiếp, ghi thẳng Postgres — cắt phần lớn độ trễ); ingest theo block dời sang T3.4.

- [ ] 🔶 **T3.0 (A, M): Boundary contract v3 + synthetic fix.** *(mới, chặn T3.0b/T3.1)* Sửa `boundary-contract.md` → v3: endpoint transfer theo khoảng block (mọi địa chỉ); ngữ nghĩa loop có dịch thời gian (epoch offset `block_time` + salt `tx_hash`); quyết định giữ/bỏ v1. Mock server hiện thực v3; synthetic: `block_time` thật theo vị trí block + lịch sử chuyển tiếp cho ví trung gian (③); golden fixtures `data_api_v3`.
  - AC: 4 owner approve PR contract; fixtures v3 + test cả hai phía xanh; 2 vòng loop sinh event **mới** (dedup_key khác, event-time tăng); synthetic `block_time` cùng thang với data thật.
- [ ] 🔶 **T3.0b (B, M): Poller theo block + consumer ghi bronze + silver từ bronze.** *(mới)* Poller kéo theo khoảng block, 1 con trỏ, chỉ produce Kafka (giữ gate/giá/DLQ/metrics); consumer group riêng Kafka → raw zone + bronze (stateless, đối tượng HPA của T3.5); job làm sạch (stream T2.3) đổi nguồn **Kafka → bronze Delta** → silver.
  - AC: không mất/trùng so với poller cũ trên cùng window (đếm dedup_key); thời gian 1 lượt không phụ thuộc số ví; bronze đủ row khi consumer bị kill giữa chừng; **silver = bronze đã dedup** (đếm `dedup_key` duy nhất khớp); xóa checkpoint làm sạch + chạy lại → silver dựng lại identical từ bronze (không cần Kafka).
- [ ] 🔶 **T3.1 (B, M): Alert Job (Problem 1) — đường nóng.** Spark Structured Streaming **đọc thẳng Kafka** (không đọc silver); enrich bằng label registry (T3.3a — tạm dùng seed YAML nếu T3.3a chưa xong), nạp lại định kỳ + broadcast; rule `FUND_MM→CEX ≥$1M`, loại nội bộ cùng entity (tái dùng `gold/transform.py`); dedup có watermark; sink: Postgres upsert `alert_id` (`provisional`) + topic `alerts.v1`. ~~+ Delta gold song song~~ (stream không ghi gold).
  - Cách nạp bảng tham chiếu: driver đọc bảng nhãn + baseline lúc khởi động, **giữ bản broadcast trong bộ nhớ**, làm mới khi quá 10–15 phút hoặc version Delta đổi. **Cấm stream-static join** với bảng Delta (Delta đọc lại bảng tĩnh ở mỗi micro-batch). Ngưỡng `config/gold.yaml` nạp lại cùng chu kỳ (phục vụ vòng phản hồi T4.7).
  - AC: synthetic ① bắt, ② loại, ③ bắt khi ví trung gian có nhãn deposit (T3.3a), ④ đúng; ngưỡng đọc từ config; **độ trễ p95 ≤ 30s @ replay 100x** (đo T3.7); kill job giữa chừng → không alert trùng trong Postgres; đổi version bảng nhãn → stream dùng bản mới trong ≤ 15 phút mà không restart; log/metric chứng minh **không** đọc bảng tham chiếu mỗi micro-batch.
- [ ] **T3.2 (B, L): NetFlow Job (Problem 2).** Sliding event-time window 10p/1p per entity; managed state; determinism test (tốc độ replay khác nhau → output identical); recovery drill thành bài test tự động.
  - 🔶 Đọc thẳng Kafka; output mode **update** → Postgres (`provisional`, cập nhật mỗi bước 1p); bản `final` do batch (T3.3c). Watermark chốt theo độ lệch event-time đo được (ingest theo block → lệch nhỏ).
  - AC: synthetic ④ netflow đúng từng cửa sổ; drill kill-pod pass trong CI; 🔶 freshness p95 ≤ 60s sau khi cửa sổ đóng.
- [ ] 🔶 **T3.3a (C, M): Label registry v2.** *(mới, AD10)* Registry = toàn bộ ví CEX/FUND trong eth-labels + **deposit address** suy ra từ lịch sử (nhận từ ngoài rồi chuyển tiếp vào hot wallet CEX ≥ N lần trong T giờ); Delta SCD2 (`label_version`, `valid_from/valid_to`, `confidence`); stream đọc bản mới nhất.
  - AC: số giao dịch FUND_MM→CEX ≥$1M trên data thật > 0 (hiện = 0); sample tay 20 deposit address đúng sàn; label đổi → version mới, bản cũ tra lại được theo event-time.
- [ ] 🔶 **T3.3b (C, M): Baseline z-score (WS4).** *(mới)* Batch tính median/MAD per entity × giờ-trong-ngày (30–90 ngày) → bảng Delta → stream broadcast; `z_score` điền vào alert, severity theo AD8(2).
  - AC: `z_score` non-null với entity có đủ lịch sử; benchmark broadcast vs shuffle join (dùng chung bảng số T3.3d).
- [ ] 🔶 **T3.3c (C, M): Đối soát provisional → final + reliability.** *(tách từ T3.3)* Batch recompute từ silver, MERGE `final`/`retracted` vào Postgres + gold (cấm hạ cấp — AD8 cập nhật); reliability % = provisional giữ nguyên khi thành final.
  - AC: reliability % xuất được mỗi lượt đối soát; stream ghi sau batch không đè `final`.
- [ ] **T3.3d (C, M): Spark Batch validation + benchmark.** *(🔶 T3.3 cũ, đã tách T3.3a–c; 🔷 phần alpha + sweep tách sang T4.7 — làm sau khi bài 1 và 2 xong)* Validation job (GE toàn diện trên gold); **doc benchmark trước/sau tối ưu** trên các job batch đã có (đối soát T3.3c, label registry T3.3a, baseline T3.3b): partitions, broadcast join, cache, AQE, executor memory, ANALYZE→CBO.
  - AC: bảng số trước/sau ≥2 chỉ số cải thiện có chú thích; GE suite chạy trên toàn bộ bảng gold.
- [ ] **T3.4 (A, S): Late-arriving + DLQ tooling.** Chính sách late data (watermark/dedup cửa sổ), tool inspect + replay DLQ.
  - 🔶 Ingest theo block → event đến đúng thứ tự, chính sách chủ yếu cho "late-data wave" của load profile; late quá watermark → chỉ batch (T3.3c) bắt lại.
  - AC: message lỗi vào DLQ kèm lý do; tool replay DLQ chạy được.
- [ ] 🔷 **T3.5a (D, S): Load test local + baseline throughput.** *(mới — phần không phụ thuộc K8s của T3.5)* Replay `loop` + `speed 10x/100x` (loop có replay epoch — T3.0) trên stack local; đo throughput ceiling (msg/s trước khi lag không hồi phục), độ trễ alert p95 dưới burst, lag hồi phục; `maxOffsetsPerTrigger` tuning. Số này là **mốc so sánh** cho T3.5 trên K8s.
  - AC: bảng số throughput/latency/lag tại 10x và 100x trên local; ~~Grafana chụp được~~ 🔷 Spark UI (input rate vs processing rate) + chuỗi số từ script chứng minh burst → tồn đọng hồi phục.
- [ ] 🔶 **T3.7 (D, S): Đo độ trễ đường nóng + `docs/design/slo.md`.** *(mới)* Mốc thời gian theo chặng (poller nhận → Kafka header; stream xử lý; Postgres ghi; dispatcher gửi); định nghĩa SLO = thời gian thực từ lúc event xuất hiện ở API đến lúc tới người dùng. 🔷 Giai đoạn local (chưa có observability): stream ghi mẫu độ trễ vào **bảng Postgres `latency_samples`** (serving — không phải gold, không phá determinism AD8) + **script tính p50/p95 theo chặng**. Đồng thời expose cùng số đo dạng Prometheus histogram (code sẵn, bật bằng env) để T4.8 chỉ cần scrape.
  - AC: script in p50/p95 từng chặng; số đo baseline trước T3.1 (đường batch) và sau T3.1 (đường nóng). ~~dashboard thấy p50/p95~~ → panel Grafana ở T4.8.

> **Checkpoint 2 (cuối tuần 6):** alert đúng trên synthetic ground truth; benchmark tuning có số. 🔶 + alert đi đường nóng, độ trễ p95 đo được ≤ 30s; label registry v2 cho ra alert thật FUND_MM→CEX trên data thật. 🔷 + **toàn bộ luồng dữ liệu chạy end-to-end trên local** (checklist `local-run.md` §4 pass: Data API → poller → Kafka → stream/alert → Postgres/`alerts.v1` → dispatcher; Kafka → bronze/silver → batch → gold/final); load test local có số (T3.5a). ~~HPA scale thật dưới load; security baseline đạt~~ → dời CP3.

### Phase 4 — 🔷 K8s + hardening + drill (Tuần 7–8) → CP3

> 🔷 **Đưa luồng dữ liệu đã chốt ở Phase 3 lên K8s**, rồi lấy bằng chứng rubric #8 (scaling), #10 (security), #11 (fault tolerance) trên cluster. Điểm xuất phát: manifest CP1 tại commit `9dffb0f` (kind + Helm Bitnami + kube-prometheus-stack đã chạy được 2026-10-14). Nguyên tắc: **không đổi logic ứng dụng ở phase này** — chỉ đổi cấu hình (env/Secret/Service DNS, bảng khác biệt: `local-run.md` §6).
>
> Thứ tự (🔷 observability cuối cùng, sau K8s): **Tuần 7:** T4.0a (D) → T4.0b (B+D) ‖ T3.6 (A+D) ‖ T4.6 (C) · **Tuần 8:** T4.8 observability (D, đầu tuần) → T3.5 (D) ‖ T4.1 (D+B) ‖ T4.4 (A, sau T4.8) ‖ T4.3 RCA (All, sau T4.8 — cần timeline Grafana/Loki) ‖ T4.2 (B+C) ‖ T4.7 (C).
>
> 🔷 **Bài toán 3 (alpha) bắt đầu ở phase này** — điều kiện vào: CP2 đạt (bài 1 + 2 chạy đúng trên đường nóng + đường chính xác, label registry v2 cho ra alert thật). T4.6/T4.7 chạy trên stack local hoặc K8s đều được (không phụ thuộc T4.0).

- [ ] 🔷 **T4.0a (D, M): Cluster + stateful trên K8s.** *(mới)* Khôi phục từ `9dffb0f`: `infra/k8s/` (kind-config, namespace, quota, limitrange), `infra/helm/` (Kafka/MinIO/Postgres Bitnami — **chưa cài** kps/Loki/kafka-exporter, để T4.8), `scripts/cluster-up|down` (bỏ bước 8a–8c monitoring tới T4.8), `docs/design/infra-ram.md`; thêm topic `alerts.v1`. Đo lại RAM.
  - AC: mọi pod stateful Ready; topic đủ 3 (`transfers.v1` 12p, `.dlq`, `alerts.v1`); RAM ghi vào `infra-ram.md`.
- [ ] 🔷 **T4.0b (B+D, M): Ứng dụng lên K8s theo kiến trúc AD9.** *(mới)* Deployment poller (1 replica, Data API v3, PVC con trỏ), Deployment consumer bronze, `SparkApplication` (spark-operator) cho alert/netflow stream + silver stream, CronJob batch (gold/đối soát/label registry/baseline), Deployment dispatcher; Secrets cho MinIO/Postgres/Telegram; PodMonitor/ServiceMonitor.
  - AC: checklist `local-run.md` §4 pass trên K8s với **cùng kết quả** như local (đếm silver/gold/alerts khớp trên cùng window replay); độ trễ alert p95 không tệ hơn local quá 20%.
- [ ] **T3.5 (D, M): Autoscaling + load test (theo AD7).** *(🔷 chuyển từ Phase 3)* Deploy stream job qua spark-operator (`SparkApplication`, cluster mode); ~~HPA/KEDA trên poller~~ 🔶 **HPA/KEDA trên consumer ghi bronze** (tín hiệu Kafka lag; poller giữ 1 replica — AD7 cập nhật); dynamic allocation min 1/max 3 executors + graceful decommission cho stream job; load test = replay `--loop --speed 100x` (🔶 loop có dịch thời gian — T3.0); tuning resource requests/limits. 🔷 So sánh với mốc local T3.5a.
  - AC: Grafana chụp được (🔷 sau T4.8; trước đó dùng `kubectl get hpa -w` + Spark UI) (a) ~~poller~~ 🔶 consumer bronze replicas tăng và (b) executor Spark tăng khi load; consumer lag hồi phục sau load; không OOM; kill-executor giữa chừng không mất state (decommission migrate state store thành công); 🔶 độ trễ alert vẫn ≤ SLO trong burst.
- [ ] **T3.6 (🔷 A+D, M): Security & Governance.** *(🔷 chuyển từ Phase 3)* RBAC, K8s Secrets (không secret nào trong git), MinIO bucket policy + SSE, TLS in-transit, audit log (bảng + Kafka audit topic). 🔶 Thêm ACL topic `alerts.v1`; role Postgres (stream ghi, Streamlit chỉ đọc). 🔷 Phần không phụ thuộc K8s (MinIO policy, role Postgres, audit log, scan secret) làm được sớm trên local nếu A rảnh sau T3.4.
  - AC: scan repo không có secret; audit log ghi được event "ai chạy job nào khi nào".
- [ ] **T4.1 (D, M): Fault tolerance drills + DR.** Pod-kill drill (tầng app + tầng K8s), PVC backup/restore, node drain; DR runbook.
  - AC: kill giữa chừng → không mất không trùng (kiểm bằng đếm dedup key); restore drill có video/log. 🔶 Thêm drill đường nóng: kill alert stream giữa burst → Postgres không có alert trùng/mất, độ trễ hồi phục < 2 phút.
- [ ] **T4.2 (B+C, M): Serving + Dashboard.** Hot/cold policy (Postgres 30 ngày / Parquet cold); Streamlit: alert feed, NetFlow chart, replay control.
  - 🔶 Job hot/cold chỉ còn làm retention/archive — **không nằm trên đường alert** (stream ghi thẳng Postgres, AD9). Streamlit đọc Postgres + nhận push từ dispatcher (T4.5); hiển thị trạng thái `provisional/final/retracted`. 🔷 Mục "độ tin cậy tín hiệu" (hit-rate theo quỹ/ngưỡng) thêm sau khi T4.7 xong.
  - AC: dashboard đọc dữ liệu thật replay; hot/cold chuyển dữ liệu >30 ngày.
- [ ] **T4.3 (All, S): RCA post-mortem.** Tiêm 1 failure có chủ đích (VD: broker down / price API 500), viết post-mortem timeline → root cause → action.
  - AC: bài post-mortem hoàn chỉnh trong `docs/`.
- [ ] **T4.4 (🔷 A, S): Alert rules vận hành.** Grafana alert rules (lag, job failure, ingest stall) → Telegram/email. *(🔷 phụ thuộc T4.8)*
  - AC: test fire 1 rule, nhận notification.
- [ ] 🔶 **T4.5 (B/D, S): Alert dispatcher.** *(mới, AD9 — 🔷 làm sớm ở tuần 5 trên local, owner D)* Consumer `alerts.v1` → đẩy Telegram + Streamlit (dùng chung bot với T4.4 nhưng khác kênh: nghiệp vụ vs vận hành); gửi cập nhật khi alert chuyển `final`/`retracted`; idempotent theo `alert_id`.
  - AC: alert synthetic ① tới Telegram trong SLO; restart dispatcher không gửi trùng.
- [ ] 🔷 **T4.8 (D, M): Observability — tích hợp cuối cùng, sau K8s.** *(mới)* Cài kube-prometheus-stack + Loki + kafka-exporter theo pin `versions.md` §6 (values khôi phục từ `9dffb0f`); PodMonitor/ServiceMonitor cho poller, consumer bronze, stream (Spark metrics), dispatcher; dashboard `sm-cp1` (khôi phục từ `35ab93e`) + panel mới: độ trễ theo chặng (T3.7), alert count, executor count, HPA replicas, consumer lag. Không sửa code ứng dụng (metrics đã expose sẵn).
  - AC: Prometheus `up=1` cho mọi target; dashboard hiện đủ chặng đường nóng + đường chính xác; Loki truy vết được log 1 alert từ poller tới dispatcher; số p95 trên Grafana khớp script T3.7.
- [ ] 🔷 **T4.6 (C, S): Thu chuỗi giá chi tiết (bài toán 3).** *(mới — làm sau bài 1 + 2)* Job Python định kỳ lấy giá theo phút/giờ cho ETH/WBTC (+ chỉ số thị trường nếu chốt Open Question #4) → bảng Delta `gold/prices` (dimension giá). Độc lập với giá daily của poller (giá daily chỉ dùng tính `value_usd`).
  - AC: bảng giá phủ toàn window dữ liệu (~66 ngày) ở độ phân giải đã chốt; chạy lại không trùng (MERGE theo token × timestamp); thiếu giá được đánh dấu, không tự điền bằng giá tương lai (tránh look-ahead).
- [ ] 🔷 **T4.7 (C, M): Alpha analysis + sweep ngưỡng + vòng phản hồi (bài toán 3).** *(tách từ T3.3d — làm sau bài 1 + 2)* Batch join alert `final` × bảng giá (T4.6): hit-rate sau cảnh báo ở các horizon (vd 1h/4h/24h) so với baseline thời điểm ngẫu nhiên; sweep ngưỡng (tĩnh $1M/$5M vs z-score — T3.3b). Đầu ra: (a) bảng `gold/alpha` + hit-rate tổng hợp vào Postgres → dashboard "độ tin cậy tín hiệu" (T4.2); (b) báo cáo CSV + markdown → team duyệt → cập nhật `config/gold.yaml` → stream nạp lại (T3.1).
  - AC: hit-rate xuất CSV + markdown kèm baseline + khoảng tin cậy; bảng sweep đo được Success Metric #5 (ngưỡng động vs tĩnh); đổi ngưỡng trong config → stream áp dụng không cần restart.

> **Checkpoint 3 (cuối tuần 8):** drill kill-pod + restore + HPA chạy live trước cả nhóm. 🔷 + pipeline trên K8s cho kết quả khớp local (T4.0b); security baseline đạt (T3.6); observability đủ chặng + Loki truy vết (T4.8); bài toán 3 có báo cáo hit-rate + sweep ngưỡng (T4.7).

### Phase 5 — Docs + tự chấm (Tuần 9)

- [ ] **T5.1 (All, M): Docs hoàn chỉnh + rubric self-assessment.** Kiến trúc cuối, ingestion design, streaming design (exactly-once trình bày đúng là *effectively-once*), storage design, scaling study, security/compliance doc (dữ liệu public, không PII, HA mức config), bảng tự chấm 11/11 kèm link artifact.
  - AC: mỗi rubric area có ≥1 link đến code/config/drill/dashboard.

### Phase 6 — Demo (Tuần 10)

- [ ] **T6.1 (All, S): Demo video + slide + buffer.** Kịch bản demo: replay 100x → alert nổ → HPA scale → Grafana → dashboard; thu video.
  - AC: video ≤10 phút, chạy trơn từ script demo.
  - 🔶 "Alert nổ" ở 100x chỉ đúng khi loop có dịch thời gian (T3.0); chiếu thêm panel latency breakdown (T3.7) — "event → Telegram trong X giây".
  - 🔷 Câu chuyện demo: luồng dữ liệu chứng minh đúng trên local (Phase 3) → cùng luồng chạy trên K8s cho kết quả khớp + scale + chịu lỗi (Phase 4).

## Risks and Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| RAM máy dev không đủ cluster | High | Kiểm chứng T1.4; giảm Loki, Spark local mode; nâng cấp máy/nhượng 1 máy phụ |
| Seed list ít sự kiện ≥$1M | High | ~~Đếm ngay trên data T2.1~~ ~~**RESOLVED 2026-10-13**: đo trên data v2 (119,473 transfers, ~66 ngày) = **4,555 sự kiện stablecoin ≥$1M** (USDC 2,913 + USDT 1,642) — dư cho alert demo; ETH/WBTC ≥$1M-proxy = 0 (dòng CEX window là stablecoin — đúng thực tế)~~ 🔶 **MỞ LẠI 2026-10-14:** 4,555 là đếm mọi chiều; riêng FUND_MM → CEX trực tiếp ≥$1M = **0** (stablecoin: 3,656 FUND_MM → ví không nhãn; ETH ≥300: 1,794 FUND_MM → ví không nhãn). Quỹ nạp sàn qua deposit address → mitigation = **T3.3a** (label registry v2) |
| 🔶 Contract v3 rơi vào tuần 4, đẩy lùi T3.1 | High | Phương án lùi: giữ v1, làm đường nóng T3.1 trước, ingest theo block dời sang T3.4 (xem đường găng CP2) |
| 🔶 Heuristic deposit address gán nhầm → alert sai | Med | Ngưỡng ≥N lần chuyển tiếp trong T giờ + cột `confidence`; sample tay; reliability % (T3.3c) phát hiện |
| 🔶 Micro-batch Spark + ghi Delta song song làm tăng độ trễ đường nóng | Med | Đo theo chặng (T3.7) trước khi tối ưu; Delta gold ghi ở query riêng nếu chặn |
| 🔷 K8s dồn về tuần 7–8 → lỗi tích hợp phát hiện muộn, D quá tải | High | Pipeline CP1 **đã chạy trên kind** (rủi ro hạ tầng đã được khử một lần); manifest giữ nguyên ở `9dffb0f`; Phase 4 chỉ đổi cấu hình, không đổi logic (bảng khác biệt `local-run.md` §6); Dockerfile + CI build image giữ liên tục; T3.6 chia A+D, T4.0b chia B+D; phần security không phụ thuộc K8s làm sớm trên local |
| 🔷 "Chạy được trên local" nhưng lệch trên K8s (DNS, Secret, tài nguyên) | Med | AC T4.0b = **cùng kết quả** với local trên cùng window replay (đếm silver/gold/alerts); config 12-factor qua env từ đầu |
| 🔷 Observability dồn về tuần 8 → (a) tuần 4–7 debug/load test "mù" hơn; (b) bằng chứng rubric #7 (dashboard, alert rules, RCA timeline) và ảnh chụp scale #8 dồn vào 1 tuần; (c) D quá tải tuần 8 | High | (a) code đã expose metrics + log có cấu trúc + Spark UI + script p50/p95 (T3.7) từ Phase 3 — T4.8 không sửa code; (b) values Helm + dashboard đã có sẵn từ CP1 (`9dffb0f`/`35ab93e`), T4.8 là khôi phục + thêm panel; (c) chia T4.4 cho A, T4.1 cho D+B; nếu kẹt: Loki để sau, giữ Prometheus + Grafana |
| 🔷 Bài toán 3 dồn về tuần 7–8 → thiếu thời gian, hoặc ít alert thật để thống kê | Med | Điều kiện vào = CP2 đạt (label registry v2 đã cho alert thật); T4.6 làm từ tuần 7, không phụ thuộc K8s; nếu kẹt: báo cáo hit-rate tối thiểu 1 horizon (1h) + sweep 2 ngưỡng, dashboard "độ tin cậy" để sau |
| 🔶 Owner C ôm 4 task (T3.3a–d) trong tuần 4–6 | Med | Cân nhắc chuyển T3.3c (đối soát) cho B sau khi T3.1 xong, hoặc T3.3d benchmark sang tuần 7 |
| Infra yak-shaving nuốt tuần | High | AD6 freeze; pin version; chỉ cắt artifact, không thêm infra |
| Drift giữa dev và K8s | Med | Cùng image; config qua env; manifests trong repo từ tuần 1 |
| Etherscan rate limit/API đổi | Med | Pace 5 req/s + tenacity; bronze immutable nên chỉ scrape 1 lần |
| Exactly-once bị hỏi xoáy "thật không" | Med | Trình bày đúng thuật ngữ effectively-once + demo drill |
| Mock server (host) chết giữa load test/demo | Med | poller retry + circuit breaker tự hồi phục; tắt sleep + chạy cùng máy với cluster |

## Open Questions

1. "Multiple diverse sources" có tính synthetic là một nguồn? Nếu không → +1 API thương mại (+2 ngày, tuần 2).
2. Chấm bằng repo+video hay demo trực tiếp?
3. Tiêu chí "tín hiệu đủ giá trị" alpha analysis — ~~quyết định tại CP2~~ 🔷 quyết định tại CP3 khi có hit-rate (bài toán 3 dời sau bài 1 + 2 — T4.7).
4. 🔶 **(nghiệp vụ)** Stablecoin nạp sàn có tính là "xả hàng" không? Rule hiện coi 10M USDT như 10M ETH (ví dụ §3.3 cũng là USDT), nhưng ngành thường đọc stablecoin vào sàn là **sức mua**. Lựa chọn: (a) giữ nguyên; (b) chỉ ETH/WBTC là tín hiệu xả; (c) giữ cả hai, gắn nhãn hướng theo token. Đổi = sửa `BUSINESS.md` → cần cả team quyết.
5. ~~🔶 Data API v3: giữ endpoint v1 song song hay thay hẳn?~~ **Chốt 2026-10-14:** giữ `/v1/*` deprecated tới khi T3.0b verified, gỡ ở contract v3.1 (`boundary-contract.md` §2.6).
6. ~~🔶 Duyệt toàn bộ refactor AD9/AD10 tại CP review~~ **✅ Duyệt 2026-10-14** — đã cập nhật `architecture.md` (§2–§4, §5, §9, §10 mới) + `boundary-contract.md` v3.0.
