# Changelog — kế hoạch & quyết định

> Lịch sử thay đổi của `tasks/plan.md` (kế hoạch hiện hành) và `tasks/todo.md` (trạng thái). Hai file đó
> chỉ ghi **phương án đang áp dụng**; mọi phương án đã bị thay, lý do đổi và nhật ký verify chi tiết nằm ở đây.
> Bản đầy đủ trước đợt tái cấu trúc 2026-10-15: `git show 1ed2281:tasks/plan.md` · `git show 1ed2281:tasks/todo.md`.

## 1. Dòng thời gian quyết định

| Ngày | Thay đổi | Lý do / ghi chú |
|---|---|---|
| 2026-09 | Boundary contract v1 = Kafka `transfers.v1` + pydantic `Transfer` | khởi tạo |
| 2026-09 | Contract v2.0 = Data API v1 tự định nghĩa, poll theo địa chỉ (AD1) | tách Bài 1 / Bài 2, Bài 2 đối xử API như nguồn ngoài thật |
| 2026-09-30 | AD7 scaling model: HPA chỉ cho tầng stateless; stream scale bằng Spark native | review scaling |
| 2026-10-13 | AC T2.1 sửa: "≥50 seed ví có data trong window" (bỏ "≥90% × 170 ví ≥8 tuần") | 70% seed v1 inactive trong window — % trên list chết vô nghĩa (Risk #2, `ingestion.md` §7) |
| 2026-10-13 | AD8 gold modeling: netflow tách 2 bảng; severity hybrid; alert bị loại chỉ thành metric | chốt trước T2.4 (`gold.md`) |
| 2026-10-14 (1) | **AD9** tách luồng Real-time / luồng Batching; **AD10** label registry tách khỏi seed list; **contract v3.0** (theo khoảng block, cursor khóa tổng, replay epoch). Duyệt cả 4 owner | review sau CP1: (1) alert ra từ batch sau silver/gold → không đạt alert < 60s; (2) poller theo ví → 1 lượt tăng tuyến tính theo số ví × rate limit; (3) registry = 50 ví seed → **0 giao dịch FUND_MM → CEX trực tiếp** (stablecoin ≥$1M: 3,656 FUND_MM → ví không nhãn; 335 giao dịch ~$948M chuyển tiếp vào CEX trong 24h). Nghiệp vụ `BUSINESS.md` giữ nguyên |
| 2026-10-14 (2) | **K8s dời về Phase 4** (tuần 7–8); Phase 3 chạy local (compose + app trên host). Gỡ `infra/k8s`, `infra/helm`, `scripts/cluster-*`, `scripts/ram-report.ps1`, `docs/design/infra-ram.md`, `platform/Dockerfile.spark` — khôi phục từ `9dffb0f` ở T4.0a | chứng minh luồng dữ liệu đúng tách biệt với hạ tầng; pipeline CP1 đã chạy được trên kind |
| 2026-10-14 (3) | **Observability dời về cuối cùng, sau K8s (T4.8)**; gỡ `infra/prometheus`, `infra/grafana` + 3 service compose (khôi phục từ `35ab93e`) | thứ tự tích hợp = luồng dữ liệu (local) → K8s → observability; code metrics trong app giữ nguyên |
| 2026-10-14 | **Contract v3.1**: thêm `WS /v3/stream`; Bài 2 thu thập **hai luồng độc lập** (listener real-time → Kafka; batch ingest → raw + bronze, không Kafka) — `architecture.md` §10.5 | poller REST chỉ là mô phỏng; production real-time = websocket của node, dữ liệu đầy đủ = kéo lịch sử đã chốt |
| 2026-10-14 | Bản ghi bị quality gate loại: **bỏ + log + metric** ở cả hai luồng (không DLQ, không bảng lỗi) | đơn giản; bản gốc còn trong raw zone (chạy lại gate: T3.4) |
| 2026-10-15 | Gỡ topic `transfers.v1.dlq` + DLQ khỏi poller | theo quyết định trên |
| 2026-10-15 | Đổi tên package theo đường dữ liệu: `rules/` (dùng chung), `batch/{silver,gold}/`, `smplatform/spark.py`; luồng Real-time sẽ ở `realtime/` | tên cũ (`stream/`, `gold/`) trộn tiêu chí "cách chạy" và "tầng dữ liệu", lệch với AD9 |
| 2026-10-15 | **Thứ tự thực hiện Phase 3: hoàn thành từng luồng** — Track A (Batching) → Track B (Real-time) → Track C (nối hai luồng) | quyết định của người điều phối; **tiêu chí CP2 không đổi** (vẫn cần cả hai luồng); mốc tuần cần team chốt lại |
| 2026-10-15 | MinIO local: `minio/minio:RELEASE.2025-07-23T15-54-02Z` → `bitnamilegacy/minio:2025.7.23-debian-12-r3` (+ `minio-client`) | upstream đã gỡ image khỏi Docker Hub/quay; cùng MinIO 2025.7.23 như K8s CP1 — chạm AD6, cần team xác nhận |
| 2026-10-15 | Compose: `POSTGRES_PORT` đổi cổng host | máy dev có Postgres riêng chiếm 5432 |
| 2026-10-15 | **Fix netflow**: mỗi sự kiện chỉ thuộc đúng W/step cửa sổ chứa nó (bản cũ gán thêm 1 cửa sổ thừa ở rìa sau) | phát hiện khi đối chiếu độc lập trên dữ liệu thật (36/80 dòng lệch); test cũ chỉ kiểm 2 cửa sổ căn đúng lưới |
| 2026-10-15 | Gỡ poller v1 (`poller.py`, `poller_cli.py`, `state.py`) | điều kiện AC T3.0b: trên cùng cửa sổ poller lấy 13,133 bản ghi, batch ingest 16,636 (superset, poller bỏ sót 21%) |
| 2026-10-15 | **Label registry tới phase K8s chỉ dùng dữ liệu seed** (seed list + `config/manual_labels.yaml`, tự bổ sung khi thiếu); eth-labels đầy đủ thay vào sau | quyết định của người điều phối — không tải eth-labels lúc này |
| 2026-10-15 | Heuristic deposit address: **N = 3 lần chuyển tiếp trong T = 24h** (tạm chọn, `config/gold.yaml` → `registry`) | để luồng chạy được; hiệu chỉnh khi có eth-labels + sample tay |
| 2026-10-15 | **Job Spark ở local chạy trong container `spark-job`** (khôi phục `platform/Dockerfile.spark`, pin bookworm = Java 17); simulator / batch ingest / publish vẫn trên host; CI build image này | Spark trên host dùng JVM của máy (OpenJDK 11.0.0.2 lỗi TLS, không tải được `hadoop-aws`) nên không đọc/ghi được MinIO qua `s3a`; container Java 17 là cùng image cho K8s. Bỏ đường tạm "sao bronze ra local" |
| 2026-10-16 | **Đính chính CP1:** "2 alert thật" là synthetic ①④ còn vai trò cũ Alameda → Binance (seed v1) | phát hiện khi lần chạy toàn bộ dữ liệu cho 0 alert thật vào hot wallet; chi tiết §4 (CP1) |
| 2026-10-16 | **Bỏ quality gate ở khâu thu thập (T3.0g)**: batch ingest chỉ landing → raw; bronze v2 suy ra từ raw (loader, giữ mọi bản ghi); kiểm tra + gắn giá + quarantine ở silver bằng `rules/quality.py`; bảng giá `prices_daily` (`batch/prices/job.py`). Real-time: listener chỉ chuyển tiếp, job stream dùng chính bộ luật Spark của silver (team đã chốt). Thay quyết định 2026-10-14 "gate bỏ + log + metric" | bản bị gate bỏ là mất dấu vết trong bronze và sửa giá không cập nhật được silver (G3); gate Python và luật Spark là hai bộ luật phải giữ đồng bộ. Hệ quả: gỡ `ingest/gate.py`; thiếu giá ⇒ `missing_price` (không còn `value_usd = 0`); T3.4 thu nhỏ (không còn "chạy lại gate") |
| 2026-10-15 | Tái cấu trúc `plan.md` / `todo.md` theo track + tách task gộp hai luồng (bảng §2) | plan cũ xếp theo tuần, lẫn 2 luồng, nhiều lớp 🔶/🔷/gạch ngang |
| 2026-10-22 | **T3.3c — quy tắc đối soát:** `provisional` chỉ ghi đè `provisional` (thay "chỉ chặn ghi đè `final`" — nay chặn cả `retracted`); `final` ⇄ `retracted` ghi đè nhau. "Giữ nguyên" trong reliability % = thành `final` cùng severity; mẫu số chỉ gồm alert đã chốt. Lý do rút thêm `source_missing` (gold + Postgres), `no_transactions` (netflow), `rule_not_met` (provisional mồ côi, chỉ Postgres). Recall tính từ alert `provisional` đầu tiên | `retracted` cũng là kết quả đã chốt của batch; severity là thứ người nhận cảnh báo thấy; dữ liệu lịch sử trước khi luồng Real-time chạy không phải "bỏ lỡ" (`gold.md` §2.3) |
| 2026-10-22 | **Chia nhánh:** `feature/architect` chỉ code phần batch (Track A, phần batch của Track C: T3.3c, T3.3d; Bài toán 3: T4.6, T4.7); Track B (Real-time) làm ở nhánh khác | quyết định của người điều phối; tiêu chí CP2 không đổi — nối hai luồng khi nhánh Real-time merge |
| 2026-11-12 | **Tách luồng Batching thành service riêng** `batch/` (package `smbatch`, `pyproject`/tests/Dockerfile/`compose.batch.yml`/workflow `batch.yml` riêng); gỡ Kafka sink + `contracts/` Transfer v1 + `kafka-python` khỏi batch; Delta của batch dưới `lakehouse/lake/batch/{raw,bronze,silver,gold}`; `delta-spark==3.3.2`. Chuẩn bị gộp với `dev_manh` (Real-time giữ `platform/`, package `smplatform`) vào `dev` — kế hoạch `tasks/merge-plan-dev.md` | quyết định của người điều phối, Mạnh đồng ý: hai nhánh sửa hai cây thư mục rời nhau; luồng Real-time đã ghi `lake/{bronze,silver,gold}` (mỗi bảng Delta 1 job ghi) |

## 2. Đổi ID task trong đợt tái cấu trúc 2026-10-15

| Cũ | Mới | Ghi chú |
|---|---|---|
| T3.0d phần (b) "job làm sạch đổi nguồn Kafka → bronze" | **T3.0e** (Track A) | đã xong 2026-10-15 (commit ghi "T3.0d(b)") |
| T3.0d phần (a) listener | **T3.0d** (Track B) | giữ ID |
| T3.0 phần "lịch sử chuyển tiếp ≥ N lần cho ví trung gian (③)" | **T3.0f** (Track A) | phần còn lại của T3.0; T3.0 đóng |
| T4.5 dispatcher | giữ **T4.5**, xếp vào Phase 3 Track B | plan cũ đã ghi "làm sớm tuần 5 trên local" |
| T3.3 (task gốc) | đã tách T3.3a–d từ 2026-10-14 | không còn xuất hiện như một task riêng |
| T4.0 (task gốc) | đã tách T4.0a (cluster + stateful) / T4.0b (ứng dụng) từ 2026-10-14 | như trên |

## 3. Phương án đã bị thay

- **Ingest:** poller REST v1 kéo theo từng ví (T2.1) → ~~poller kéo theo khoảng block + consumer riêng ghi raw/bronze~~ → hai luồng thu thập độc lập (v3.1). Poller đã gỡ 2026-10-15.
- **Đối tượng HPA/KEDA (AD7):** poller (CPU + Kafka lag) → ~~consumer ghi bronze (consumer group, trần 12 replica)~~ → **batch ingest worker** (backlog block, bảng lease Postgres); listener 1 replica.
- **Key Kafka:** `address` → `from_address` (mỗi transfer chỉ fetch 1 lần; giữ thứ tự theo ví gửi cho multi-hop).
- **Stream ghi gold:** ~~stream ghi Delta gold song song~~ → stream **không** ghi gold; gold = `final` do batch.
- **Silver:** đọc thẳng Kafka (T2.3) → suy ra từ bronze (T3.0e).
- **Observability local:** ~~compose profile `observability` (Prometheus v3.5.0 + Grafana 12.1.0 + kafka-exporter)~~ → chỉ sau K8s (T4.8).
- **DLQ:** topic `transfers.v1.dlq` + tool inspect/replay DLQ (T3.4 cũ) → bỏ; T3.4 thành tool chạy lại gate trên raw zone.
- **Phương án lùi khi contract v3 trễ:** "giữ endpoint v1 + poller theo ví, làm T3.1 trước, ingest theo block dời sang T3.4" — hết hiệu lực (T3.0 + T3.0b đã xong).
- **Alpha / sweep ngưỡng:** từng nằm trong T3.3 (Phase 3) → tách thành T4.6/T4.7, làm sau khi bài 1 + 2 xong. Open Question #3 (tiêu chí "tín hiệu đủ giá trị") dời từ CP2 sang CP3.
- **Gỡ `/v1/*`:** dự kiến contract ~~v3.1~~ → v3.2, sau khi T3.0b verified (đã verified 2026-10-15 — chờ 4 owner duyệt).
- **Thứ tự tuần Phase 3 cũ** (thay bằng thứ tự theo track ở trên):
  - Tuần 4: T3.0 + T3.0s (A) ‖ T3.3a (C — tạm chạy trên silver hiện có) ‖ T3.7 (D)
  - Tuần 5: T3.0d → T3.1 (B) ‖ T3.0b batch ingest (D) ‖ T3.3b (C)
  - Tuần 6: T3.2 (B) ‖ T3.3c + T3.3d (C) ‖ T4.5 dispatcher + T3.5a load test local (D) ‖ T3.4 (A)

### Rủi ro / câu hỏi đã đóng

- Risk "Seed list ít sự kiện ≥$1M": RESOLVED 2026-10-13 (4,555 sự kiện stablecoin ≥$1M mọi chiều) → **mở lại 2026-10-14** vì riêng FUND_MM → CEX trực tiếp = 0 → chuyển thành mitigation T3.3a (risk vẫn mở trong plan).
- Risk "Contract v3 rơi vào tuần 4, đẩy lùi T3.1": đóng 2026-10-15 (T3.0 phần REST xong).
- Risk "Spark `s3a` chưa kiểm trên máy dev" (JVM host OpenJDK 11.0.0.2 lỗi TLS): đóng 2026-10-15 — job Spark chạy trong container Java 17 (`spark-job`).
- Risk "Registry 50 ví seed cho 0 giao dịch FUND_MM → CEX": đóng 2026-10-15 (T3.3a: 1,269 alert thật); thay bằng risk độ chính xác của heuristic deposit.
- Risk "Micro-batch Spark + ghi Delta song song làm tăng độ trễ luồng Real-time": đóng theo thiết kế (stream không ghi gold).
- Open Question #5 (giữ v1 song song?): chốt 2026-10-14 — giữ `/v1/*` deprecated tới khi T3.0b verified.
- Open Question #6 (duyệt refactor AD9/AD10): duyệt 2026-10-14.

## 4. Nhật ký verify chi tiết (nguyên văn từ plan/todo trước tái cấu trúc)

### Phase 1

- **T1.2** — fixtures 4 valid + 12 invalid, `test_transfer_v1_valid/invalid.py` + `test_data_api_contract.py` xanh (py3.12, 2026-10-10). v2.0: biên giới đổi sang Data API tự định nghĩa, fixtures biên giới `simulator/tests/fixtures/data_api_v1/`.
- **T1.3** — 170 ví (FUND_MM 78 · CEX 88 · OTHER 4; Binance 13/Coinbase 18/OKX 10/Bybit 8), `test_seed_addresses.py` assert trọn AC (code: `simulator/scripts/build_seed_addresses.py`). Seed list v2 = 50 ví (2026-10-13, xem T2.1).
- **T1.4** — kind v0.33 + node v1.34.0; manifests `infra/k8s/`, values `infra/helm/`, scripts `scripts/cluster-up.ps1|.sh`; images pinned `bitnamilegacy`; `docs/design/infra-ram.md` ĐẠT 2026-09-28 (~1.6 GiB idle, smoke produce/consume OK). Gỡ khỏi repo 2026-10-14, khôi phục ở T4.0a.
- **T1.5** — `test_seeding.py` + `test_determinism.py` (12 test) xanh 2026-10-09.
- **T1.6** — `test_bronze.py` (5 test: roundtrip identical · time travel v0 · partition prune · append-only · CLI) xanh trên Python 3.12, 2026-10-10.
- **T1.7** — pin version toàn bộ (helm chart, image, spark) → `docs/design/versions.md`; INFRA FREEZE từ đầu tuần 2 (Spark 3.5.x + delta-spark, chốt tại T2.3).

### Phase 2

- **T2.1** (✅ 2026-10-10 + 2026-10-13) — 92/92 test xanh (pytest py3.12) · backfill thật Etherscan **V2** (V1 deprecated — client đã migrate): 88,574 transfers, window 9 tuần, span dataset 63.2 ngày, resume 2 pass không trùng · offset clamp fix (V2 free = 1000/trang) · poller chạy trong cluster (Deployment `smart-money/poller`) với tới mock trên host qua `host.docker.internal` (D1: 172.18.0.1 là gateway VM Docker Desktop, không phải host) · Kafka 12 partitions (alter từ 3) · bronze MinIO đọc lại delta-rs OK (value_usd join Binance daily) · DLQ bắt lỗi schema kèm lý do · mock server fix race (lock sqlite connection). **Risk #2 RESOLVED 2026-10-13** (`ingestion.md` §7): root cause = page-pagination nuốt ví >10k records (Binance 14 = 0) + V2 tokentx thiếu logIndex đụng PK · AC mới "≥50 ví có data trong window" → ĐẠT 50/50 · seed list **v2 = 50 ví** (CEX 20 · FUND_MM 29 · OTHER 1 + pin Binance 14) do `simulator/scripts/census_seed.py` chốt · walker `simulator/scripts/walk_window.py` (block-range thích ứng né trần 10k, log_index ERC-20 tổng hợp, retry rate-limit — key giới hạn 3/s) top-up **+30,891** → tổng **119,473 transfers**, window block 25,706,193 → 26,182,249 (~66 ngày), span ≥56d: 25/50 · whitelist DB = 50 (`--apply-db`) · synthetic re-seed trên v2 (dump_direct = Jump Trading → Binance 14) · simulator suite 55/55.
- **T2.2** (✅ 2026-10-10) — 55/55 test xanh. AC1: **49,942 events/s ≥ 1.000** (100x, full-range window 460k blocks, 170 addresses, 1,267 requests/12.6s qua HTTP thật — `simulator/scripts/loadtest_data_api.py`). AC2: `test_same_window_identical_at_1x_and_100x` + implicit-head variant. AC3: sort `(block_number, log_index)` đơn trang + đa trang. 7 test fail cũ đã fix (INSERT OR IGNORE nuốt CHECK whitelist → ON CONFLICT mục tiêu; clock loop modulo; SpeedBody/SeekBody/LoopBody module-level; test pagination theo contract §2.2; test clock dùng fake monotonic). Fix kiến trúc: 2 plane 2 process = 2 clock độc lập → `python -m simulator.server.run` 1 process 2 port dùng chung state. Non-seed address → 422 (decision D1).
- **T2.3** (✅ 2026-10-13) — pin pyspark 3.5.x + delta-spark 3.2.1 (catalog Delta 3.x `org.apache.spark.sql.delta.catalog.DeltaCatalog`); 49/49 platform test xanh: parse 16 golden fixtures (12 invalid → quarantine kèm reason đúng file), sink replay ×3 idempotent (MERGE dedup_key + sha2 quarantine), **kill -9** (taskkill /F /T) giữa chừng → restart `--available-now` từ checkpoint → 7 message (4 event + 2 dup + 1 hỏng) → silver đúng 4 row + quarantine đúng reason; silver Spark-ghi đọc bằng delta-rs (2 chiều với bronze T1.6). Test `test_silver_recovery.py` (tên cũ `test_stream_recovery.py`), marker `spark_slow`; Windows dev: `scripts/setup-spark-windows.ps1`; CI thêm setup-java 17.
- **T2.3a** (✅ 2026-10-13) — 10 violations ruff simulator fix · **pin ruff ==0.14.8** (ci.yml + 2 pyproject dev + pre-commit) · `ruff format` normalize 1 lần · simulator 61/61 + platform 59 passed · fix 2 bug print cp1252.
- **T2.4** (✅ 2026-10-13) — AD8 chốt 3 quyết định (`gold.md`) · replay synthetic 4 kịch bản khớp ground truth: ① $5M Jump→Binance = alert CRITICAL · ② nội bộ bị loại (metric same_entity=1, không bảng) · ③ leg1 không false-alert (multi-hop WS5 để sau) · ④ netflow W1 +1.5M / W2 −1.2M · recompute idempotent · GE suite bắt 4 loại lỗi · 60/60 platform test xanh · GE 1.24 không phá pin.
- **T2.5** (✅ 2026-10-13) — poller `/metrics` port 9100 (`sm_poller_*`) + PodMonitor → Prometheus `up=1` · kube-prometheus-stack **92.3.0** + loki **7.3.0** + prometheus-kafka-exporter **4.0.0** (image `danielqsj/kafka-exporter:v1.9.0`) · ns `monitoring` riêng, values trim · dashboard `sm-cp1` (ingest rate, DLQ theo lý do, head-vs-watermark, partition offsets, consumer lag, api errors) · pin `versions.md` §6. Gỡ cùng K8s 2026-10-14; `sm_poller_*` thay bằng `sm_ingest_*` 2026-10-15.
- **CP1** (✅ 2026-10-14) — mock server (host, loop replay) → poller (K8s, ~1.6M msgs vào `transfers.v1` 12 partitions) → stream Job trong cluster (Spark local[2], checkpoint `s3://silver/checkpoints/stream-silver`, image `smplatform:0.1.0-spark` từ `platform/Dockerfile.spark` — JRE17) → silver **161,914 rows** → gold Job → **`g_alerts` bắt 2 alert thật** (Alameda→sàn $5M CRITICAL + $1.5M HIGH) + `g_netflow` 302,093 rows · Grafana `sm-cp1` live (`sm_poller_transfers_produced_total` ~636k+, DLQ breakdown: amount>0 ×840, native-ETH token_address ×173) · deferred nhỏ: stream job bị kill ở batch 273/~323, checkpoint nguyên vẹn. Sản phẩm phụ: fix Docker Desktop WSL2 thrash ×3, Binance 14 dense-block crawl → watermark advance surgical.
  - **Đính chính 2026-10-16:** "2 alert THẬT (Alameda→sàn $5M CRITICAL + $1.5M HIGH)" thực ra là **synthetic ① (dump_direct $5M) và ④ (chân ra $1.5M của mixed_flow)**. Bằng chứng: số tiền trùng đúng kịch bản; với seed v1 (170 ví) bộ sinh synthetic chọn quỹ = Alameda Research, sàn = Binance; đổi sang seed v2 thì `tx_hash` synthetic không đổi và writer cũ `INSERT OR IGNORE` nên các dòng cũ "Alameda → Binance" còn nằm trong `simulator.db` tới khi T3.0 (upsert) ghi đè thành Jump Trading; lần chạy toàn bộ dữ liệu 2026-10-15 cho 0 alert thật đi thẳng vào hot wallet. Khớp phân tích 2026-10-14 (0 giao dịch FUND_MM → CEX trực tiếp). Alert thật đầu tiên: T3.3a.

### Phase 3 (Track A)

- **T3.0** (✅ 2026-10-15, commits `f502e74`, `8015688`) — `/v3/head` + `/v3/transfers` (cursor khóa tổng, `complete_through_block`, replay epoch qua block ảo đơn điệu), golden fixtures `data_api_v3`, `loadtest_data_api.py` → v3, `block_time` synthetic neo block thật (`time_anchor`), một nguồn đáp án (`config/expected_outputs.json` v2 + `config/synthetic_stream.jsonl`); thử trên `simulator.db` thật (block 1,461 bản ghi, 655 cặp trùng `(block, log_index)`, 10k block không trùng/thiếu).
- **T3.0b** (✅ 2026-10-15, commits `6a42ad7`, `8ee5fd7`, `1ed2281`) — Docker Postgres + MinIO thật: cửa sổ A (25,722,000–25,723,498, 16,638 bản ghi, block 1,461 bản ghi): bronze = DB trừ 2 bản `amount=0` bị gate loại, không trùng, kể cả `limit` 500 (34 trang); superset poller (poller 13,133, bỏ sót 3,503); kill -9 giữa lượt → dải làm lại (`attempts=2`), đủ khóa; không đọc vượt `head − N`; replay epoch 1 → 1,110 bản ghi khớp DB vật lý, `dedup_key` mới, `block_time` lớn hơn. **Chưa kiểm:** Spark `s3a` (JVM máy dev không tải được `hadoop-aws` từ Maven).
- **T3.0e** (✅ 2026-10-15, commit `c71ea68`) — silver = bronze đã dedup (16,636); xóa checkpoint + silver rồi chạy lại ⇒ hash nội dung identical; chạy tăng dần chỉ thêm row mới.
- **Gold → Postgres `final`** (✅ 2026-10-15, commit `287e26d`; nền của T3.3c) — `serve/store.py` + `batch/gold/publish.py`; cửa sổ B synthetic: ① CRITICAL final, ② loại, ③ không false-alert, ④ HIGH + netflow W1 2.0M/0.5M/+1.5M, W2 0.3M/1.5M/−1.2M; publish lại không đổi dòng nào; netflow cửa sổ A (2,059 + 3,215 by-token) khớp 100% với tính lại độc lập bằng pandas (sau fix `1eda5d6`).
- **T3.0f** (✅ 2026-10-15) — ③: ví trung gian không nhãn (`synthetic_address`), 4 lần nhận $100k từ 4 khách rồi chuyển
  tiếp vào hot wallet Binance (block +0…+10), quỹ chuyển $5M vào X ở block +30, X → Binance $5M sau đó; tx_hash 2 chân cũ
  giữ nguyên (re-seed cập nhật tại chỗ); synthetic 8 → 16 transfer; simulator 71 test xanh.
- **T3.3a** (✅ 2026-10-15) — `batch/registry/` (heuristic deposit Spark + SCD2 thuần Python, ghi nguyên khối chỉ khi đổi),
  `rules/transform.enrich` as-of event-time, gold job làm mới registry trước khi tính. Toàn bộ `simulator.db` trên Docker
  (ingest 953 dải / 806,534 bản ghi / 1,384 bị gate loại → bronze 805,150 → silver 805,150 = bronze dedup): registry 2,584
  (50 seed + 2,534 deposit: Kraken 1,501 · Bitget 946 · KuCoin 69 · Binance 15 · Gemini 3); gold 1,272 alert (1,269 thật —
  ETH 609 · USDT 591 · USDC 69; HIGH 966 · CRITICAL 303; Wintermute 819 · Jump 408 · FalconX 30 · Fasanara 15 — + 3
  synthetic ①③④); netflow 593,391 + by-token 924,962; Postgres 1,272 alert `final`; chạy lại `registry_written = 0`.
  Đối chiếu 10 ví deposit Binance thật (seed v1, nhãn Etherscan "Binance Dep") không dùng được: không có giao dịch nào.
- **Spark trong container** (✅ 2026-10-15) — `platform/Dockerfile.spark` (python:3.12-slim-bookworm + OpenJDK 17.0.20.1,
  pyspark 3.5.9, 1.07GB, build 1m11s); lần đầu Ivy tải 6 jar (Delta 3.2.1, hadoop-aws 3.3.4, aws-java-sdk-bundle 1.12.262 —
  ~282MB) vào volume `ivy-cache`; silver 805,150 dòng `s3a` 5m44s (gồm tải jar), gold + registry ~2 phút.
- **T3.3c phần batch** (✅ 2026-10-22, code + test — `provisional` giả lập, chưa chạy dữ liệu thật) —
  `batch/gold/retract.py` (lý do theo thứ tự rule: `source_missing` → `label_changed` → `same_entity` →
  `not_cex_destination` → `price_revised` → `below_threshold`; netflow `no_transactions`), gold job MERGE
  kết quả mới ∪ dòng rút lại, bảng gold cũ tự thêm cột `retract_reason`; `serve/store.py` (guard mới +
  `provisional_severity` + `reconcile_runs`, `ALTER … ADD COLUMN IF NOT EXISTS` cho bảng cũ);
  `batch/gold/reconcile.py` (CLI, delta-rs — không cần JVM); GE: `signal_state ∈ {final, retracted}`,
  `retract_reason` ⇔ `retracted`. Test: gold synthetic nâng ngưỡng $2M ⇒ alert $1.5M của ④ `retracted` /
  `below_threshold`, hạ lại ⇒ `final`; Postgres giả lập A–G ⇒ reliability 25%, recall 66.67%, chạy lại
  không đổi dòng nào, stream ghi muộn không đè `final`/`retracted`.
