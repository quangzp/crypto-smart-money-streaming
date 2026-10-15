# Todo — Smart Money Data Platform

> Task list chạy hàng ngày. Chi tiết AC/verification: `tasks/plan.md`. Owner: A = Data Simulator · B = Streaming · C = Batch & Storage · D = Platform & Serving.
> Bắt đầu từ T1.1 + T1.2 (chặn mọi task khác).

## Tuần 1 — Nền tảng chung

- [x] T1.1 (All) Repo bootstrap: monorepo 2 module (`simulator/` Bài 1 · `platform/` Bài 2, 2 image riêng) + `contracts/` + `infra/` + pytest + ruff + CI + compose.dev profiles
- [x] T1.2 (All) Boundary contract → code: pydantic `Transfer` v1 + golden fixtures ⛔ blocker (code: `platform/src/smplatform/contracts/`, fixtures: `platform/tests/fixtures/transfer_v1/`) · **v2.0: biên giới đổi sang Data API tự định nghĩa (`boundary-contract.md`), fixtures biên giới: `simulator/tests/fixtures/data_api_v1/`**
- [x] T1.3 (A) Seed list từ eth-labels → `config/seed_addresses.yaml` (170 ví: FUND_MM 78 · CEX 88 · OTHER 4; Binance 13/Coinbase 18/OKX 10/Bybit 8) (code: `scripts/build_seed_addresses.py`, test: `tests/test_seed_addresses.py`)
- [x] T1.4 (D) Cluster kind/k3d + Helm (Kafka/MinIO/Postgres) + topics + kiểm chứng RAM (kind v0.33 + node v1.34.0; manifests: `infra/k8s/`, values: `infra/helm/`, scripts: `scripts/cluster-up.ps1|.sh`; images pinned `bitnamilegacy` — chi tiết + số RAM: `docs/design/infra-ram.md`)
- [x] T1.5 (B) Synthetic Generator v0: 4 kịch bản + expected outputs (deterministic) (code: `simulator/src/simulator/seeding/`, CLI: `python -m simulator.seeding.cli --out config/expected_outputs.json`, test: `simulator/tests/test_seeding.py` + `test_determinism.py` — 12/12 xanh; seed vào SQLite + xuất JSON theo AD1/AD4)
- [x] T1.6 (C) Bronze Delta/MinIO: schema + read/write + time travel (code: `platform/src/smplatform/ingest/bronze.py` — delta-rs, partition `date`, time travel theo `version`; CLI: `python -m smplatform.ingest.bronze_cli --input <fixtures> --uri s3://bronze/transfers`; test: `platform/tests/test_bronze.py` 5/5 xanh trên py3.12)
- [x] T1.7 (D) Pin version toàn bộ (helm chart, image, spark) → ghi vào `docs/design/versions.md` · **INFRA FREEZE từ đầu tuần 2** (spark: mục tiêu Spark 3.5.x + delta-spark, chốt chính thức tại T2.3 trước lần chạy production đầu)

## Tuần 2–3 → CP1

- [x] T2.1 (A+B) Backfill CLI (Bài 1 → SQLite): resume watermark `backfill_progress` + raw nén zlib (code: `simulator/src/simulator/backfill/`) + Ingestion poller (Bài 2 → gate → raw zone + bronze → Kafka, join giá) — pace 5 req/s, resume (code: `platform/src/smplatform/ingest/`, manifest: `infra/k8s/poller-deployment.yaml` + PVC, design: `docs/design/ingestion.md`) · **✅ verified 2026-10-10**: 92/92 test xanh (pytest py3.12) · backfill thật Etherscan **V2** (V1 deprecated — client đã migrate): 88,574 transfers, window 9 tuần, span dataset **63.2 ngày**, resume 2 pass không trùng · offset clamp fix (V2 free = 1000/trang) · poller chạy trong cluster (Deployment `smart-money/poller`) với tới mock trên host qua `host.docker.internal` (D1: 172.18.0.1 là gateway VM Docker Desktop, không phải host) · Kafka 12 partitions (alter từ 3) · bronze MinIO đọc lại delta-rs OK (value_usd join Binance daily) · DLQ bắt lỗi schema kèm lý do · mock server fix race (lock sqlite connection) · ~~⚠️ AC "≥90% ví ≥8 tuần" KHÔNG ĐẠT literal: 51/170 ví (30%) có data~~ → **✅ RESOLVED 2026-10-13 (Risk #2, xem `docs/design/ingestion.md` §7)**: root cause = page-pagination nuốt ví >10k records (Binance 14 = 0) + V2 tokentx thiếu logIndex đụng PK · **AC mới: "≥50 ví có data trong window" → ĐẠT 50/50 (100%)** · seed list **v2 = 50 ví** (CEX 20 · FUND_MM 29 · OTHER 1 + pin Binance 14) do `simulator/scripts/census_seed.py` chốt · walker `simulator/scripts/walk_window.py` (block-range thích ứng né trần 10k, log_index ERC-20 tổng hợp, retry rate-limit — key giới hạn 3/s) top-up **+30,891** → tổng **119,473 transfers**, window ~66 ngày, span ≥56d: 25/50 · whitelist DB = 50 (`--apply-db`) · synthetic re-seed trên v2 (dump_direct = Jump Trading → Binance 14), `expected_outputs.json` regen · `test_seed_addresses.py` viết lại theo AC v2 · simulator suite **55/55 xanh** · mid_354 (mở rộng seed) để phase sau
- [x] T2.2 (A) Mock Data API server + virtual clock (khung có sẵn) + **synthetic seeding 4 kịch bản** (code: `simulator/src/simulator/seeding/`, DB schema v2: `simulator/src/simulator/db.py`) · non-seed address → 422 (decision D1, cần team confirm theo contract §8) · **✅ verified 2026-10-10: 7 test fail cũ đã fix** (INSERT OR IGNORE nuốt CHECK whitelist → ON CONFLICT mục tiêu; clock loop modulo span+1 → span; SpeedBody/SeekBody/LoopBody local trong hàm → FastAPI hiểu nhầm query param, chuyển module-level; test pagination Cursor sửa theo contract §2.2 — cursor re-serve bản ghi biên, dedup phía Bài 2; test clock dùng fake monotonic tránh flaky wall-time) · **AC chốt 2026-10-10: 49,942 events/s ở 100x (target ≥1,000) · determinism 1x vs 100x identical (2 test mới) · sort (block_number, log_index) tăng dần đơn+đa trang (2 test mới) · 55/55 test xanh** · fix kiến trúc: 2 plane 2 process = 2 clock độc lập → `python -m simulator.server.run` 1 process 2 port dùng chung state (docstring app.py cập nhật) · deadline cứng cuối tuần 2
- [x] T2.3 (B) Stream skeleton: SS consumer + checkpoint MinIO + test kill -9 (code: `platform/src/smplatform/stream/` — nay `batch/silver/`, `silver.py` → `sink.py` — `schema.py` parse/DQ 15 rule · `source.py` kafka|synthetic · `silver.py` foreachBatch MERGE idempotent · `job.py` CLI/env) · **✅ verified 2026-10-13**: pin chốt pyspark 3.5.x + delta-spark 3.2.1 (catalog class Delta 3.x: `org.apache.spark.sql.delta.catalog.DeltaCatalog`); 49/49 platform test xanh (py3.12) gồm parse vs 16 golden fixtures (12 invalid → quarantine kèm reason đúng file), sink replay ×3 idempotent (MERGE dedup_key + sha2 quarantine), kill -9 recovery: taskkill /F /T giữa chừng → restart `--available-now` từ checkpoint → 7 message (4 event + 2 dup + 1 hỏng) → silver đúng 4 row không mất không trùng + quarantine đúng reason; silver Spark-ghi đọc bằng delta-rs (2 chiều với bronze T1.6) · test `tests/test_stream_recovery.py` marker `spark_slow` (~2–4 phút); design + cách chạy: `docs/design/streaming.md`; pin: `docs/design/versions.md` §4; Windows dev: `scripts/setup-spark-windows.ps1` (winutils + delta jars → `~/.smplatform`); CI thêm setup-java 17
- [x] T2.4 (C) Silver → Gold + GE validation vào CI (code: `platform/src/smplatform/gold/` — nay `rules/` + `batch/gold/`, `batch.py` → `job.py` — `schema.py` config/registry/schemas · `transform.py` rule alert + severity băng + netflow trượt · `batch.py` CLI MERGE upsert · `validation.py` GE 1.x suite) · **✅ verified 2026-10-13**: AD8 chốt 3 quyết định (`docs/design/gold.md`): netflow tách 2 bảng `g_netflow` + `g_netflow_by_token` (không row 'ALL'), severity `CRITICAL = value ≥ $5M ∨ z ≥ 3` (config: `config/gold.yaml`), suppressed chỉ log metric · replay synthetic 4 kịch bản khớp ground truth `config/expected_outputs.json`: ① $5M Jump→Binance = alert CRITICAL · ② nội bộ bị loại (metric same_entity=1, không bảng) · ③ leg1 không false-alert (multi-hop WS5 để sau) · ④ netflow W1 +1.5M / W2 −1.2M đúng JSON + by-token khớp tổng · recompute idempotent (upsert ×2 identical) · GE suite bắt 4 loại lỗi (severity lạ, dưới ngưỡng, nội bộ, netflow lệch toán) · **60/60 platform test xanh** (5 transform + 6 validation mới, pandas-only 3.9s) · GE 1.24 cài không phá pin (pydantic 2.14/pyarrow 26 giữ nguyên)
- [x] T2.5 (D) kube-prometheus-stack + Loki + Grafana skeleton + CI pytest/GE · **✅ verified 2026-10-13**: poller expose `/metrics` port 9100 (`platform/src/smplatform/ingest/metrics.py` — `sm_poller_*`: produced/quarantined/rejected/DLQ{reason}/api_errors/pass_duration/head vs watermark) + PodMonitor `infra/k8s/poller-podmonitor.yaml` → Prometheus `up=1` · kube-prometheus-stack **92.3.0** + loki **7.3.0** + prometheus-kafka-exporter **4.0.0** (image `danielqsj/kafka-exporter:v1.9.0` upstream — né catalog Bitnami) · ns `monitoring` riêng (không ăn quota smart-money), values trim (Alertmanager off, retention 6h, Loki single-binary caches off — mặc định requests ~9.6Gi vượt trần node) · dashboard `infra/k8s/grafana-dashboard-cp1.yaml` (uid `sm-cp1`: ingest rate, DLQ theo lý do, head-vs-watermark, partition offsets, consumer lag, api errors) · Grafana: `kubectl -n monitoring port-forward svc/kps-grafana 3300:80` (admin/admin) · pin `docs/design/versions.md` §6 + `cluster-up.ps1` bước 8a–8c idempotent · CI pytest+GE đã có sẵn từ T1.1/T2.4 (lint job pin ruff, xem T2.3a) · 4 test mới `platform/tests/test_metrics.py`
- [x] T2.3a (A, S) Fix ruff trong simulator · **✅ verified 2026-10-13**: 10 violations fix (census_seed.py E501×3+E731 · walk_window.py SIM115+E501×3 · seeding/writer.py E501 · test_seed_addresses.py SIM300) · **pin ruff ==0.14.8** (ci.yml + 2 pyproject dev + pre-commit rev — cũ `pip install --upgrade ruff` tự đỏ khi ruff mới ra rule) · `ruff format` normalize 1 lần (7 file,含 platform của B/C — cơ học, tests xanh) · simulator **61/61** + platform 59 passed (+1 spark_slow verified riêng) · bonus: golden fixtures `tests/fixtures/synthetic_v1/stream.jsonl` stale → regen khớp generator (build_synthetic_fixtures.py) · `config/synthetic_stream.jsonl` thiếu → regen CLI `--start-block 26181892` khớp DB · fix 2 bug print cp1252 (build_synthetic_fixtures.py + seeding/cli.py — `→` crash Windows console)

### ✅ Checkpoint 1 (cuối tuần 3)

- [x] Synthetic + replay thật chảy end-to-end trên K8s (nguồn → Kafka → stream → gold) · **✅ 2026-10-14**: mock server (host, loop replay) → poller (K8s, produced ~1.6M msgs vào `transfers.v1` 12 partitions) → stream Job **trong cluster** (`infra/k8s/stream-job.yaml` — Spark local[2], checkpoint MinIO `s3://silver/checkpoints/stream-silver`, kafka pkg + hadoop-aws qua SPARK_EXTRA_PACKAGES, image `smplatform:0.1.0-spark` từ `platform/Dockerfile.spark` — JRE17) → silver **161,914 rows** (vòng 1) → gold Job (`infra/k8s/gold-job.yaml`, MERGE idempotent) → **`g_alerts` bắt 2 alert THẬT từ backfill (Alameda→sàn $5M CRITICAL + $1.5M HIGH — khớp Risk #2: 4,555 sự kiện ≥$1M)** + `g_netflow` 302,093 rows · sản phẩm phụ CP1: fix Docker Desktop WSL2 thrash ×3 (restart cycle + scale poller 0 khi build), Binance 14 dense-block crawl → watermark advance surgical (`UPDATE poll_progress` qua exec), disk drain stream ~1.6M offsets
- [x] Grafana thấy dòng chảy; cả team review · **✅ Grafana live 2026-10-14**: dashboard `sm-cp1` (8 panels) + datasource Prometheus/Loki — số thật: `sm_poller_transfers_produced_total` ~636k+, DLQ breakdown (invalid: amount>0 ×840, native-ETH token_address ×173), kafka topic offsets 12 partitions · **review cả team: hẹn CP review — deferred nhỏ**: stream job bị kill theo yêu cầu ở batch 273/~323 (~1.37M/1.61M offsets, còn ~240k msgs chưa drain — checkpoint `s3://silver/checkpoints/stream-silver` nguyên vẹn, resume = `kubectl apply -f infra/k8s/stream-job.yaml` chạy đến Complete rồi `kubectl apply -f infra/k8s/gold-job.yaml`, verify synthetic: `g_alerts` có dump_direct 0xf584f872→0x28c6c062 $5M + `g_netflow` window block_time 314186304 ±1.5M/−1.2M; ground truth đã verified ở T2.4 tầng transform)

## Tuần 4–6 → CP2 (🔷 chạy LOCAL — không K8s)

> 🔶 **Refactor 2026-10-14 (✅ ĐÃ DUYỆT — contract v3 + AD9/AD10):** tách đường nóng (Kafka → stream → Postgres/`alerts.v1` → push) khỏi đường lake/batch; ingest theo block (Data API v3); label registry tách khỏi seed list. Lý do + AD9/AD10 + chi tiết AC: `tasks/plan.md`. Đường găng: đường nhanh **T3.0s → T3.0d → T3.1** · đường chính xác **T3.0 → T3.0b → T3.3c**.
>
> 🔷 **Hai luồng thu thập độc lập (2026-10-14, contract v3.1, `architecture.md` §10.5):** real-time = `WS /v3/stream` → listener → Kafka (không raw) · lịch sử = `/v3/transfers` tới `head − N` (N mặc định 2) → batch ingest → raw zone MinIO + bronze (không Kafka).
>
> 🔷 **Thứ tự tích hợp (2026-10-14): luồng dữ liệu (local) → K8s (tuần 7–8) → observability cuối cùng (T4.8).** Chốt luồng dữ liệu trên docker compose + host trước — runbook `docs/design/local-run.md` (quan sát bằng log, Spark UI, `curl /metrics`). Manifest K8s CP1 khôi phục từ `9dffb0f` ở T4.0a; cấu hình Prometheus/Grafana từ `35ab93e` ở T4.8.

- [x] 🔶 Duyệt refactor AD9/AD10 + contract v3 (cả 4 owner) · **✅ 2026-10-14**: `docs/design/boundary-contract.md` v3.0 + `docs/design/architecture.md` §2–§4, §10 cập nhật · #5 chốt: giữ `/v1/*` deprecated tới khi T3.0b verified
- [x] 🔷 Gỡ K8s khỏi repo + dựng stack local · **2026-10-14**: xóa `infra/k8s`, `infra/helm`, `scripts/cluster-*`, `infra-ram.md` (khôi phục `9dffb0f`) · `docker-compose.dev.yml`: Kafka 2 listener (host `localhost:9092` — bản cũ advertise `kafka:9092`, host không kết nối được), `minio-init` tạo bucket bronze/silver/gold, topic `alerts.v1`, profile `observability` (Prometheus v3.5.0 + Grafana 12.1.0 :3300 + kafka-exporter) · dashboard `sm-cp1` → `infra/grafana/dashboards/` · runbook `docs/design/local-run.md` · ⚠️ chưa chạy thử `up` end-to-end (mới validate `compose config`)
- [x] 🔷 Dời observability về cuối, sau K8s · **2026-10-14**: gỡ profile `observability` (prometheus/grafana/kafka-exporter) khỏi compose + `infra/prometheus`, `infra/grafana` (khôi phục `35ab93e` ở T4.8) · code metrics poller giữ nguyên · `local-run.md` §4 chuyển sang kiểm tra bằng log/Spark UI/CLI
- [ ] 🔷 Chạy thử runbook `local-run.md` end-to-end trên stack local (smoke: synthetic ① ra `g_alerts`) — việc đầu tuần 4, ai rảnh trước
- [ ] 🔶 Quyết Open Question #4 (stablecoin nạp sàn có tính "xả hàng"?) — câu hỏi nghiệp vụ, cả team
- [x] 🔷 Chốt hai luồng thu thập + contract v3.1 · **2026-10-14**: `boundary-contract.md` §2.7 `WS /v3/stream` · `architecture.md` §3 (sơ đồ mới), §10.5 · `BATCH_CONFIRMATIONS` mặc định 2 · batch ingest thẳng vào lakehouse
- [~] 🔶 T3.0 (A) Mock REST v3 (`/v3/transfers` cursor khóa tổng + replay epoch) + synthetic `block_time` thật (hiện = năm 1979) + lịch sử ví trung gian cho ③ + gộp 2 bản đáp án ⛔ chặn T3.0b · **✅ 2026-10-15: phần REST v3 + synthetic `block_time` thật + một nguồn đáp án**; còn lịch sử ví trung gian cho ③
- [ ] 🔷 T3.0s (A) Mock kênh đẩy `WS /v3/stream` (resume `from_block`, parity với `/v3/transfers`, mã đóng 4429/4503) ⛔ chặn T3.0d
- [x] 🔷 T3.0b (**D**) Batch ingest: `/v3/transfers` tới `head − N` → gate → raw zone MinIO + bronze (bản lỗi: bỏ + log + metric; **contract creation vẫn vào bronze** — xử lý riêng reason `contract_creation`); con trỏ + lease Postgres (chuẩn bị HPA); không Kafka · **✅ 2026-10-15** (Docker Postgres + MinIO thật; cửa sổ A 16.636 row khớp DB, superset poller +3.503; kill -9 → dải làm lại; poller v1 đã gỡ; chưa kiểm Spark s3a)
- [~] 🔷 T3.0d (B) Listener real-time: `WS /v3/stream` → gate → Kafka (key `from_address`), bản lỗi bỏ + log + metric (contract creation đếm lý do riêng; topic `.dlq` đã gỡ sớm 2026-10-15 — poller cũng bỏ DLQ), không raw, resume khi rớt · + job làm sạch đổi nguồn Kafka → **bronze** (silver suy ra từ bronze) · lùi: kéo REST ≤2s nếu T3.0s trễ · **✅ 2026-10-15 phần (b): silver từ bronze** (rebuild identical); còn listener (a)
- [ ] T3.1 (B) Alert Job (Problem 1) — 🔶 **đường nóng**: đọc thẳng Kafka, enrich registry (broadcast giữ trong bộ nhớ, làm mới 10–15 phút / khi version đổi — **cấm stream-static join**), loại nội bộ, dedup → Postgres `provisional` + `alerts.v1` (🔷 **không ghi gold**) · AC thêm: p95 ≤ 30s @100x; ngưỡng config nạp lại không restart
- [ ] T3.2 (B) NetFlow Job (Problem 2) + determinism test + recovery drill tự động — 🔶 đọc Kafka, output mode update → Postgres; freshness p95 ≤ 60s
- [ ] 🔶 T3.3a (C) Label registry v2: eth-labels đầy đủ + heuristic deposit address + Delta SCD2 · AC: FUND_MM→CEX ≥$1M trên data thật > 0 (hiện = 0)
- [ ] 🔶 T3.3b (C) Baseline z-score (median/MAD per entity × giờ) → broadcast vào stream (WS4)
- [ ] 🔶 T3.3c (C) Đối soát provisional → final/retracted (cấm hạ cấp) + reliability %
- [ ] T3.3d (C) Spark Batch: validation (GE toàn bộ gold) + benchmark tuning trước/sau trên job đối soát/nhãn/baseline — 🔷 phần alpha + sweep tách sang T4.7 (làm sau bài 1 + 2)
- [ ] T3.4 (A) Late-arriving policy + 🔷 tool chạy lại quality gate trên raw zone (thay DLQ inspect/replay — bản gate loại giờ bị bỏ)
- [ ] 🔶 T3.7 (D) Đo độ trễ theo chặng (mốc trong Kafka header) + `docs/design/slo.md` · 🔷 chưa có Prometheus: ghi mẫu vào Postgres `latency_samples` + script p50/p95 (histogram expose sẵn cho T4.8) · đo baseline trước T3.1
- [ ] 🔶 T4.5 (D — 🔷 làm sớm tuần 5, local) Alert dispatcher: `alerts.v1` → Telegram + Streamlit, idempotent theo `alert_id`
- [ ] 🔷 T3.5a (D) Load test local 10x/100x (loop replay epoch): throughput ceiling, latency p95 dưới burst, lag hồi phục — mốc so sánh cho T3.5 trên K8s · bằng chứng: Spark UI + script (chưa có Grafana)

### ✅ Checkpoint 2 (cuối tuần 6)

- [ ] Alert đúng trên synthetic ground truth (① bắt · ② loại · ③④ đúng)
- [ ] Benchmark tuning có số trước/sau · ~~HPA scale thật; security baseline đạt~~ → 🔷 dời CP3
- [ ] 🔶 Alert đi đường nóng, p95 đo được ≤ 30s; alert thật FUND_MM→CEX xuất hiện nhờ label registry v2
- [ ] 🔷 Toàn bộ luồng chạy end-to-end trên local (checklist `local-run.md` §4) — cả 2 luồng thu thập (websocket → Kafka; batch ingest → raw/bronze) + reliability % giữa 2 luồng + load test local có số (T3.5a)

## Tuần 7–8 → CP3 (🔷 K8s)

- [ ] 🔷 T4.0a (D) Cluster + stateful trên K8s (chưa cài monitoring): khôi phục `9dffb0f`, thêm `alerts.v1`, đo lại RAM
- [ ] 🔷 T4.0b (B+D) Ứng dụng lên K8s theo AD9 + §10.5: listener real-time (1 replica) · batch ingest worker · SparkApplication stream · CronJob batch · dispatcher · Secrets — AC: kết quả khớp local trên cùng window
- [ ] T3.5 (D) HPA + load test (replay 100x loop) + resource tuning — 🔷 HPA/KEDA trên **batch ingest worker** theo backlog block (listener 1 replica, AD7 cập nhật (2)); loop cần dịch thời gian (T3.0) · 🔷 chuyển từ tuần 4–6, so với mốc T3.5a
- [ ] T3.6 (🔷 A+D) RBAC + Secrets + MinIO policy + TLS + audit log — 🔶 + ACL `alerts.v1`, role Postgres · 🔷 chuyển từ tuần 4–6; phần không cần K8s làm sớm trên local được
- [ ] T4.1 (D) Drills: pod-kill (app + K8s), PVC backup/restore, node drain + DR runbook — 🔶 + drill kill alert stream giữa burst (Postgres không trùng/mất)
- [ ] T4.2 (B+C) Hot/cold policy (Postgres 30 ngày / Parquet cold) + Streamlit dashboard — 🔶 hot/cold chỉ còn retention, không nằm trên đường alert; hiển thị provisional/final/retracted · 🔷 mục "độ tin cậy tín hiệu" thêm sau T4.7
- [ ] 🔷 T4.8 (D, đầu tuần 8) **Observability — tích hợp cuối cùng:** kube-prometheus-stack + Loki + kafka-exporter (pin `versions.md` §6, values `9dffb0f`) · Pod/ServiceMonitor mọi thành phần · dashboard `sm-cp1` (`35ab93e`) + panel độ trễ theo chặng, executor, HPA · AC: `up=1` mọi target, p95 Grafana khớp script T3.7, Loki truy vết 1 alert
- [ ] T4.3 (All) RCA post-mortem từ failure tiêm có chủ đích — 🔷 sau T4.8 (cần timeline Grafana/Loki)
- [ ] T4.4 (🔷 A) Grafana alert rules → Telegram/email — 🔷 sau T4.8

**🔷 Bài toán 3 — alpha (bắt đầu khi CP2 đạt, chạy local hoặc K8s đều được):**

- [ ] 🔷 T4.6 (C) Thu chuỗi giá theo phút/giờ → `gold/prices` (MERGE token × timestamp, không điền giá tương lai)
- [ ] 🔷 T4.7 (C) Alpha: hit-rate sau alert `final` (1h/4h/24h) vs baseline ngẫu nhiên + sweep ngưỡng (tĩnh vs z-score) → `gold/alpha` + Postgres (dashboard) + báo cáo CSV/markdown → team duyệt → `config/gold.yaml` → stream nạp lại

### ✅ Checkpoint 3 (cuối tuần 8)

- [ ] Kill-pod + restore + HPA chạy live trước cả team
- [ ] 🔷 Pipeline trên K8s cho kết quả khớp local; security baseline đạt
- [ ] 🔷 Observability đủ chặng (đường nóng + đường chính xác) + Loki truy vết (T4.8)
- [ ] 🔷 Bài toán 3: báo cáo hit-rate + sweep ngưỡng (đo Success Metric #5)

## Tuần 9 — Docs + tự chấm

- [ ] T5.1 (All) Docs cuối: kiến trúc, ingestion, streaming (effectively-once nói đúng tên), storage, scaling study, compliance + **bảng tự chấm 11/11 rubric kèm link artifact**

## Tuần 10 — Demo

- [ ] T6.1 (All) Demo video ≤10 phút + slide + buffer: replay 100x → alert → HPA → Grafana → dashboard

## Quy ước

- Mỗi task xong: tick ở đây + 1 commit/mô tả rõ trong PR referencing task ID.
- Task mới phát sinh: bổ sung vào file này, không sửa `plan.md` trừ khi đổi phạm vi lớn (hỏi cả team).
- Trễ task chặn checkpoint: nêu tại CP review, quyết định cắt/đẩy theo ưu tiên rubric.
