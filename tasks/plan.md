# Implementation Plan — Smart Money Data Platform

> Đội hình 4 người (A = Data Simulator · B = Streaming · C = Batch & Storage · D = Platform & Serving) · 10 tuần ·
> Python · Spark bắt buộc · K8s bắt buộc (cho Bài 2, ở Phase 4).
> Thiết kế: `docs/design/architecture.md` (§3 sơ đồ, §10 AD9/AD10) + `docs/design/boundary-contract.md` (v3.1).
> **File này chỉ ghi phương án đang áp dụng** (task, owner, phụ thuộc, AC). Trạng thái từng ngày: `tasks/todo.md`.
> Lịch sử quyết định, phương án đã bị thay, nhật ký verify chi tiết: `tasks/changelog.md`.

## Overview

Nền tảng dữ liệu streaming end-to-end trên domain Smart Money Tracking, đáp ứng 11 yêu cầu rubric. Hai bài con chỉ
tiếp xúc qua **Data API** (HTTP) theo `boundary-contract.md`:

- **Bài 1 — Data Simulator** (owner A): backfill Etherscan thật → SQLite; mock Data API v3 (REST `/v3/*` + WS
  `/v3/stream`) với đồng hồ ảo (speed / seek / loop có replay epoch). Chạy trên host, không Docker/K8s.
- **Bài 2 — Platform** (owner B/C/D): hai luồng **độc lập từ khâu thu thập** (AD9, `architecture.md` §3, §10.5):
  - **Luồng Batching (`final`):** `GET /v3/transfers` tới `head − N` (đã chốt, N mặc định 2) → **batch ingest**
    (chỉ landing) → raw zone (MinIO) → **bronze** (suy ra từ raw, giữ mọi bản ghi) — thẳng vào lakehouse, **không qua
    Kafka** → silver (suy ra từ bronze; **kiểm tra chất lượng + gắn giá ở đây**) → Spark batch
    (gold, đối soát, label registry, baseline) → gold Delta + `final` vào Postgres. Batch **nuôi stream** bằng bảng
    tham chiếu (nhãn + deposit address SCD2, baseline z-score) — không nằm trên đường cảnh báo (AD10).
  - **Luồng Real-time (`provisional`, p95 ≤ 20–30s):** `WS /v3/stream` (đẩy, chưa chốt) → **listener real-time** (chỉ
    chuyển tiếp, không lưu raw) → Kafka `transfers.v1` → Spark Structured Streaming (kiểm tra bằng chính bộ luật của
    silver `rules/quality.py`, rồi Alert + NetFlow) → Postgres + topic
    `alerts.v1` → dispatcher → Streamlit / Telegram. Stream **không** ghi gold.
  - Hai luồng gặp nhau ở **kho phục vụ Postgres** (`final` ghi đè `provisional`, cấm hạ cấp) và **bảng tham chiếu**.
- **Bài toán 3 (alpha):** giữ trong nghiệp vụ, làm **sau khi bài 1 + 2 xong** (T4.6, T4.7).

**Môi trường:** Phase 1–2 đã chạy trên K8s (CP1). Phase 3 chạy **local** (docker compose + ứng dụng trên host —
`docs/design/local-run.md`). Phase 4 đưa cùng luồng lên K8s rồi mới tích hợp observability (thứ tự: luồng dữ liệu →
K8s → observability).

## Architecture Decisions (hiện hành)

- **AD1 — Hai bài con, biên giới Data API.** Bài 2 đối xử API như nguồn ngoài thật (retry, circuit breaker), cấm biết
  phía sau là mock hay nguồn thật. Contract **v3.1**: `GET /v3/transfers` theo khoảng block (cursor khóa tổng
  `(block_number, log_index, tx_hash)` + `complete_through_block`), loop có replay epoch, `block_time` đơn điệu cùng thang
  thời gian thật; `WS /v3/stream` đẩy block mới, nội dung từng block identical với `/v3/transfers` (parity). `/v1/*`
  deprecated, gỡ ở v3.2 (cần 4 owner duyệt).
- **AD2 — Spark Structured Streaming** (không engine tự viết); exactly-once hiệu dụng = checkpoint + sink idempotent
  (`foreachBatch` MERGE). Job alert/netflow **đọc thẳng Kafka**; silver **suy ra từ bronze** (Delta source đọc tăng
  dần); stream không ghi gold.
- **AD3 — Delta Lake trên MinIO:** time travel = versioning, medallion (raw → bronze → silver → gold), partition +
  compression.
- **AD4 — K8s kind/k3d single-node + Helm** cho Bài 2, ở **Phase 4**: stateful qua Helm Bitnami (catalog
  `bitnamilegacy`), app qua Deployment / `SparkApplication` / CronJob; HPA thật cho rubric #8. Bài 1 chạy ngoài
  cluster; app trong cluster gọi API qua `host.docker.internal`. Manifest CP1 khôi phục từ commit `9dffb0f`.
- **AD5 — Token whitelist:** ETH / USDT / USDC / WBTC (giá daily Binance klines để tính `value_usd`).
- **AD6 — Infra freeze:** pin version mọi thứ (`docs/design/versions.md`); chỉ đổi pin khi bắt buộc và ghi lý do.
- **AD7 — Scaling model:** HPA/KEDA chỉ cho tầng stateless = **batch ingest worker** (nhận dải block từ bảng lease
  Postgres; tín hiệu scale = backlog `(head − N) − con trỏ đã chốt`). Listener real-time 1 replica (một kết nối đẩy,
  giữ thứ tự). Job streaming stateful cấm HPA theo replica — scale bằng Spark native: `SparkApplication`
  (spark-operator) + dynamic allocation (`shuffleTracking`, min 1 / max 3 executors) + graceful decommission. Trần
  parallelism = **12 partition** `transfers.v1`, key `from_address`, chỉ listener produce. `maxOffsetsPerTrigger` =
  backpressure.
- **AD8 — Gold modeling** (`docs/design/gold.md`): (1) netflow tách 2 bảng `g_netflow` + `g_netflow_by_token`, cửa sổ
  trượt `[start, start+W)`; (2) severity `CRITICAL = value_usd ≥ $5M ∨ z_score ≥ 3`, còn lại `HIGH`, ngưỡng trong
  `config/gold.yaml`; (3) alert bị loại chỉ thành metric + log. Vòng đời tín hiệu `provisional` (stream) → `final`
  (batch) hoặc `retracted`; MERGE **cấm hạ cấp** `final → provisional`. Reliability % = tỉ lệ provisional giữ nguyên
  khi thành final (mẫu số gồm cả retracted).
- **AD9 — Tách luồng Real-time / luồng Batching, hai luồng thu thập độc lập:** listener `WS /v3/stream` → Kafka (không raw) ·
  batch ingest `/v3/transfers` đã chốt → raw zone → bronze → silver (không Kafka). Lakehouse và batch không bao giờ nằm trên
  đường cảnh báo. Ngân sách độ trễ: thu thập ≤1s · Kafka <1s · stream ≤5s · sink ≤2s · UI ≤5s → p95 ≈ 15–20s; đo theo
  chặng bằng mốc trong Kafka header (không lưu cột wall-clock vào gold — giữ determinism). **Không có quality gate ở khâu thu thập
  (chốt 2026-10-16, T3.0g):** cả hai luồng chỉ chuyển tiếp/ghi nguyên bản ghi gốc; kiểm tra + gắn giá làm bằng một bộ
  luật Spark duy nhất (`rules/quality.py`) ở silver (Batching) và job stream (Real-time); bản hỏng/thiếu giá →
  quarantine kèm lý do.
- **AD10 — Label registry tách khỏi seed list; batch nuôi stream:** seed list = ví Bài 1 backfill; registry = toàn bộ
  ví CEX/FUND trong eth-labels + **deposit address suy ra bởi batch** (nhận từ ngoài rồi chuyển tiếp vào hot wallet CEX
  ≥ N lần), Delta **SCD2** (`label_version`, `valid_from/valid_to`, `confidence`); batch còn tính **baseline z-score**
  (median/MAD per entity × giờ-trong-ngày). Stream nạp lại hai bảng định kỳ (10–15 phút hoặc khi version Delta đổi),
  broadcast join — **cấm stream-static join**; batch chết → stream dùng bản gần nhất.

**Bố cục code** (theo năng lực / đường dữ liệu, không theo domain): `simulator/` · `platform/src/smplatform/{contracts,
ingest, rules (dùng chung 2 luồng), batch/{silver,gold}, realtime (T3.1), serve, spark.py, postgres.py}`.

## Task List

> Size: S ≤2 file · M 3–5 file · L >5 file (phải tách). Mỗi task: owner, phụ thuộc, AC. Kết quả verify ngắn ghi ở
> đây; chi tiết ở `tasks/changelog.md` §4.

### Phase 1 — Nền tảng chung (Tuần 1) — ✅ xong

- **T1.1 (All, S): Repo bootstrap.** Monorepo 2 module `simulator/` + `platform/`, `config/`, pytest, ruff,
  pre-commit, CI, `docker-compose.dev.yml` theo profile. AC: `pytest` sạch từ clone mới; CI xanh trên PR.
- **T1.2 (All, S): Boundary contract + Transfer schema.** `Transfer` v1 (pydantic, nội bộ Bài 2) + golden fixtures hai
  phía. AC: parse đúng fixture; sai schema bị từ chối kèm lý do; mock trả đúng shape Data API.
- **T1.3 (A, M): Seed list từ eth-labels** → `config/seed_addresses.yaml`. AC: ≥100 ví có nhãn, mỗi CEX lớn ≥5 ví,
  sample tay 20 nhãn đúng. *(Seed list chỉ là "ví cần backfill"; registry dựng ở T3.3a.)*
- **T1.4 (D, M): Cluster + stateful services** (kind + Helm Kafka/MinIO/Postgres, quota, đo RAM). AC: pod Ready, tạo
  topic, ghi RAM. *(Manifest gỡ khỏi repo, khôi phục ở T4.0a; local dùng compose.)*
- **T1.5 (B, M): Synthetic Generator** — 4 kịch bản (① dump trực tiếp $5M · ② nội bộ cùng quỹ · ③ dump qua ví trung
  gian · ④ inflow+outflow hỗn hợp), deterministic, seed vào SQLite simulator + xuất đáp án. AC: cùng seed → cùng output;
  ② đánh dấu "phải bị loại".
- **T1.6 (C, M): Bronze trên Delta/MinIO** (delta-rs, partition `date`, time travel). AC: đọc lại byte-identical; time
  travel đọc được phiên cũ.
- **T1.7 (D, S): Pin version toàn bộ** → `docs/design/versions.md`; infra freeze từ tuần 2.

### Phase 2 — Dữ liệu chảy end-to-end (Tuần 2–3) → CP1 — ✅ xong

- **T2.1 (A+B, L): Backfill + Ingestion.** Backfill Etherscan V2 → SQLite (pace ≤5 req/s, retry, resume); ingestion
  Bài 2 → gate → raw + bronze (+ Kafka ở thời điểm đó), join giá daily. AC: ≥50 seed ví có data trong window; không vượt
  rate limit; resume không trùng. Kết quả: 119,473 transfers, block 25,706,193 → 26,182,249 (~66 ngày). *(Poller v1 đã
  thay bằng T3.0b + T3.0d.)*
- **T2.2 (A, M): Mock server + virtual clock.** AC: 100x ≥1.000 events/s qua HTTP; determinism 1x vs 100x; thứ tự tăng
  dần. Kết quả: 49,942 events/s; 1 process 2 port dùng chung clock.
- **T2.3 (B, M): Stream skeleton** (Structured Streaming, checkpoint, parse Transfer v1 → silver). AC: kill -9 giữa
  chừng → restart từ checkpoint, không mất event. *(Nay là job silver của luồng Batching — T3.0e.)*
- **T2.3a (A, S): Fix ruff simulator + pin ruff 0.14.8.**
- **T2.4 (C, M): Silver → Gold** (rule alert, severity, netflow trượt, GE suite trong CI). AC: gold có dữ liệu sau replay
  synthetic; GE bắt fixture lỗi. *(Logic rule ở `rules/` dùng chung cho luồng Real-time T3.1.)*
- **T2.5 (D, M): Observability skeleton + CI.** AC: Grafana thấy metrics; CI red khi test fail. *(Hạ tầng gỡ cùng K8s,
  tích hợp lại ở T4.8; code metrics trong app giữ.)*

> **CP1 (cuối tuần 3) — ✅ 2026-10-14:** pipeline end-to-end trên K8s (mock → poller → Kafka → stream → silver 161,914
> rows → gold `g_alerts` có 2 alert) + Grafana thấy dòng chảy. *Đính chính 2026-10-16:* 2 alert đó là **synthetic ① và ④**
> (còn mang vai trò cũ Alameda → Binance từ seed v1), không phải alert thật; alert thật đầu tiên đến từ T3.3a (2026-10-15).

### Phase 3 — Luồng dữ liệu đúng + nghiệp vụ, LOCAL (Tuần 4–6) → CP2

> **Môi trường:** docker compose (Postgres, MinIO, Kafka) + ứng dụng trên host; job Spark chạy trong container `spark-job`
> (image `platform/Dockerfile.spark`, Java 17 — cùng image cho K8s). Không task nào phụ thuộc K8s hay
> Prometheus/Grafana — quan sát bằng log, SQL, Spark UI, `curl /metrics`, script.
>
> **Thứ tự thực hiện (chốt 2026-10-15): hoàn thành từng luồng** — **Track A** (Batching) → **Track B** (Real-time) →
> **Track C** (nối hai luồng + kiểm chứng toàn hệ). Trong mỗi track, task xếp theo thứ tự phụ thuộc. Tiêu chí
> CP2 không đổi (cần cả hai luồng).
>
> **Chia nhánh (2026-10-22):** nhánh `feature/architect` chỉ làm phần batch (Track A, phần batch của Track C, Bài
> toán 3); Track B (Real-time) làm ở nhánh khác.

#### Track A — Batching (`final`)

- **T3.0 (A, M): Mock REST v3 + synthetic `block_time` thật + một nguồn đáp án.** `GET /v3/head`, `/v3/transfers`
  (cursor khóa tổng + `complete_through_block`), loop có replay epoch; `block_time` synthetic cùng thang với data thật;
  gộp đáp án thành một nguồn; golden fixtures `data_api_v3`; `loadtest_data_api.py` → v3.
  - AC: fixtures v3 + test cả hai phía xanh; block > `limit` bản ghi không kẹt/không trùng; 2 vòng loop sinh event mới
    (dedup_key khác, event-time tăng); synthetic `block_time` cùng thang data thật; chỉ còn 1 file `expected_outputs.json`.
  - Kết quả ✅ 2026-10-15: đạt toàn bộ AC; thử trên `simulator.db` thật (block 1,461 bản ghi, 655 cặp trùng `(block, log_index)`).
- **T3.0b (D, M): Batch ingest.** *(phụ thuộc T3.0)* Worker kéo `/v3/transfers` tới `head − N` (`BATCH_CONFIRMATIONS`,
  mặc định 2) → raw zone (`s3://raw/`), **không lọc, không gắn giá** (từ T3.0g; bản đầu có quality gate + bronze, đã
  gỡ). Con trỏ đã chốt + bảng lease theo dải block trong Postgres (sẵn nhiều worker cho
  HPA). Không dùng Kafka.
  - AC: không mất/trùng so với ingest cũ trên cùng window (đếm `dedup_key`); kill worker giữa chừng → chạy lại đủ row
    (bronze có thể trùng, silver dedup); raw zone giữ đủ response; không bao giờ đọc vượt `head − N`; thời gian 1 lượt
    không phụ thuộc số ví; contract creation (`to_address = null`) vào bronze và đếm lý do riêng, không rơi vào nhánh
    "bỏ + log".
  - Kết quả ✅ 2026-10-15: đạt toàn bộ AC trên Docker Postgres + MinIO thật; superset poller cũ (+3,503 bản ghi). Còn
    một điểm chưa kiểm: Spark qua `s3a` trên máy dev (xem Risks).
- **T3.0e (B, S): Silver suy ra từ bronze.** *(phụ thuộc T3.0b; tách từ T3.0d)* Job làm sạch đổi nguồn Kafka → bronze
  Delta (đọc tăng dần) → silver + quarantine; giữ MERGE `dedup_key`, checkpoint.
  - AC: silver = bronze đã dedup (đếm `dedup_key` duy nhất khớp); xóa checkpoint + chạy lại → silver dựng lại identical
    từ bronze (không cần Kafka).
  - Kết quả ✅ 2026-10-15: đạt; gold + publish `final` vào Postgres chạy được trên cùng luồng (nền cho T3.3c).
- **T3.0g (D+B, M): Bỏ quality gate ở ingest — raw → bronze → silver (kiểm tra + giá ở silver).** *(phụ thuộc
  T3.0b, T3.0e; chốt 2026-10-16)* Batch ingest chỉ landing; loader raw → bronze v2 (1 dòng/transfer, `payload` JSON
  gốc, không lọc); bộ luật dùng chung `rules/quality.py` (13 luật + `missing_price`); bảng giá `prices_daily`
  (`batch/prices/job.py`) silver join để tính `value_usd`; gỡ `gate.py`. Sáu bước, mỗi bước một commit.
  - AC: bronze v2 = mọi bản ghi API trả về (không lọc); silver có cùng tập `dedup_key` và `value_usd` như silver cũ;
    bản trước đây bị gate bỏ nằm trong quarantine kèm lý do; dựng lại bronze từ raw và silver từ bronze identical;
    sửa giá + dựng lại silver cập nhật `value_usd` (bản `missing_price` vào lại silver); 1,269 alert thật vẫn ra.
  - Kết quả ✅ 2026-10-16 (toàn bộ dữ liệu, Docker Postgres + MinIO, raw zone cũ): bronze v2 = **806,534** (= mọi bản ghi
    API, không trùng); silver = **805,150**, cùng tập `dedup_key` và `value_usd`/`price_usd`/`amount` identical với silver
    cũ; quarantine = **1,384** (1,184 `amount_must_be_positive`, 200 `token_address_mismatch`); gold 1,272 alert +
    netflow 593,391 + by_token 924,962 như trước, publish lại không đổi dòng nào; registry 2,584 nhãn. Sửa giá + dựng lại
    silver và rebuild identical được kiểm bằng test (`test_silver_from_bronze.py`). Lưu ý dev Windows: loader nạp hàng
    trăm dải liền có thể cạn cổng socket (`os error 10048`) — chạy lại, loader tiếp tục từ dải còn thiếu.
  - Hệ quả: giải G3 (sửa giá) và G2 (một writer Delta) trong `fault-tolerance.md`; T3.4 thu nhỏ (không còn công cụ
    "chạy lại gate"); listener (T3.0d) không gate, job stream (T3.1/T3.2) dùng lại `rules/quality.py`.
- **T3.0f (A, S): Synthetic ③ — lịch sử ví trung gian.** *(tách từ T3.0; phục vụ T3.3a và AC ③ của T3.1)* Thêm lịch sử
  ví trung gian X chuyển tiếp vào hot wallet CEX ≥ N lần trong T giờ, để heuristic deposit gán X = CEX (`gold.md` §4).
  - AC: chạy lại seeding vẫn byte-identical theo tham số trong `config/expected_outputs.json`; đáp án ③ ghi rõ kỳ vọng
    đích (leg1 FUND_MM → X = ALERT khi X có nhãn deposit); simulator test xanh.
  - Kết quả ✅ 2026-10-15: X là ví không nhãn, 4 lần nhận $100k rồi chuyển tiếp vào hot wallet Binance trong ~2 phút,
    quỹ chuyển $5M ở block +30; tag `DEPOSIT_HISTORY` / `ALERT` / `NO_ALERT`; 16 transfer synthetic.
- **T3.3a (C, M): Label registry v2.** *(phụ thuộc T3.0e; dùng T3.0f để kiểm ③)* Registry = nhãn gốc + deposit address
  suy ra từ lịch sử (nhận từ ngoài rồi chuyển tiếp vào hot wallet CEX ≥ N lần trong T giờ; N, T trong `config/gold.yaml`,
  tạm N = 3, T = 24h); Delta SCD2 (`label_version`, `valid_from/valid_to`, `confidence`); gold enrich as-of bằng
  registry; stream đọc bản mới nhất (T3.1). **Nhãn gốc tới phase K8s:** seed list + nhãn tay (`config/manual_labels.yaml`,
  thiếu thì tự bổ sung) — thay bằng toàn bộ ví CEX/FUND trong eth-labels sau.
  - AC: số giao dịch FUND_MM → CEX ≥ $1M trên data thật > 0 (hiện = 0); sample tay 20 deposit address đúng sàn; label đổi
    → version mới, bản cũ tra lại được theo event-time.
  - Kết quả ✅ 2026-10-15 (toàn bộ `simulator.db`, 805,150 bản ghi, chạy trên Docker): registry 2,584 nhãn (50 seed +
    2,534 deposit); **1,269 alert thật** FUND_MM → CEX ≥ $1M (trước = 0), đều qua deposit; ③ synthetic = CRITICAL; SCD2 +
    as-of có test; chạy lại không ghi version mới. **Chưa kiểm được** "sample 20 deposit đúng sàn": chưa có nguồn nhãn
    thật (10 ví deposit Binance trong seed v1 không có giao dịch nào trong dữ liệu) — xem Risks.
- **T3.3b (C, M): Baseline z-score (WS4).** *(phụ thuộc T3.3a)* Batch tính median/MAD per entity × giờ-trong-ngày (30–90
  ngày) → bảng Delta → stream broadcast; `z_score` điền vào alert, severity theo AD8(2).
  - AC: `z_score` non-null với entity có đủ lịch sử; benchmark broadcast vs shuffle join (dùng chung bảng số T3.3d).
- **T3.4 (A, S): Late-arriving + cảnh báo tỉ lệ quarantine.** *(phụ thuộc T3.0g)* Chính sách late data (watermark /
  dedup cửa sổ — ingest theo block nên event đến đúng thứ tự, chính sách chủ yếu cho "late-data wave"; late quá
  watermark → chỉ batch T3.3c bắt lại). Cảnh báo khi tỉ lệ quarantine theo dải/lý do vượt ngưỡng (thay G4; phần
  "chạy lại gate" đã bỏ vì dựng lại bronze/silver từ raw đã là công cụ đó — T3.0g).
  - AC: tỉ lệ quarantine theo lý do khớp số bản ghi lỗi của fixture; vượt ngưỡng → cảnh báo; late-data wave xử lý đúng
    event-time.
  - Kết quả ✅ 2026-10-17 (code + test, chưa chạy dữ liệu thật — hoãn tới test toàn luồng): `rules/quarantine_monitor.py`
    (ngưỡng tổng + theo lý do, bỏ qua batch < `min_records`); `report_batch` ở silver sink in `[quarantine-alert]` và
    `[late-data]` (số bản muộn + ngày event-time bị chạm), **không dừng job**; ngưỡng ở `config/gold.yaml` mục `quality`.
    Silver không dùng watermark: MERGE `dedup_key` + `date` từ `block_time` ⇒ bản muộn vào đúng partition event-time.

#### Track B — Real-time (`provisional`)

- **T3.0s (A, M): Kênh đẩy `WS /v3/stream`** (contract v3.1 §2.7). Mock đẩy transfer của block mới khi đồng hồ ảo tiến
  (message `transfers` / `head`, chia part > 5000 bản ghi), resume `from_block`, mã đóng kết nối, hàng đợi gửi tối đa
  1.000 message; failure injection `4503` (mô phỏng mất websocket — RCA T4.3).
  - AC: test **parity** — gộp message đẩy == `/v3/transfers` cùng khoảng (kể cả qua ranh giới replay epoch); resume
    không mất block; ở 100x client theo kịp hoặc bị đóng `4429` đúng spec.
- **T3.0d (B, M): Listener real-time.** *(phụ thuộc T3.0s)* `WS /v3/stream` → Kafka
  `transfers.v1` (key `from_address`) **chỉ chuyển tiếp bản ghi gốc** (không gate, không giá — job stream kiểm tra bằng
  `rules/quality.py`, T3.0g); không lưu raw; resume `from_block = complete_through_block + 1` khi mất kết nối; metric
  độ trễ nhận (cho T3.7). Tái dùng `sink.py`.
  - AC: rớt kết nối giữa burst → resume không mất block, trùng được dedup; listener chết không ảnh hưởng bronze; bản ghi
    (kể cả hỏng / contract creation) vào Kafka nguyên trạng — phân loại ở job stream.
  - Phương án lùi nếu T3.0s trễ: listener tạm kéo `/v3/transfers` chu kỳ ngắn (≤ 2s, không raw) → Kafka (cùng
    định dạng bản ghi gốc); đổi sang websocket khi T3.0s xong.
- **T3.7 (D, S): Đo độ trễ theo chặng + `docs/design/slo.md`.** *(phụ thuộc T3.0d)* Mốc thời gian theo chặng (block được
  đẩy / listener nhận → Kafka header; stream xử lý; Postgres ghi; dispatcher gửi); SLO = thời gian thực từ lúc event
  xuất hiện ở API tới người dùng. Local: stream ghi mẫu vào bảng Postgres `latency_samples` (serving, không phải gold) +
  script p50/p95 theo chặng; expose cùng số đo dạng Prometheus histogram (bật bằng env) để T4.8 chỉ cần scrape.
  - AC: script in p50/p95 từng chặng; có số đo baseline trước T3.1 và sau T3.1.
- **T3.1 (B, M): Alert Job (Problem 1).** *(phụ thuộc T3.0d; dùng registry T3.3a, tạm seed YAML nếu chưa có)* Spark
  Structured Streaming đọc thẳng Kafka; kiểm tra + gắn giá bằng `rules/quality.py` (cùng bộ luật silver); enrich bằng label registry nạp lại định kỳ + broadcast; rule `FUND_MM → CEX ≥
  $1M`, loại nội bộ cùng entity (tái dùng `rules/transform.py`; code ở `smplatform/realtime/`); dedup có watermark; sink
  Postgres upsert `alert_id` (`provisional`, qua `serve/store.py`) + topic `alerts.v1`. Không ghi gold.
  - Nạp bảng tham chiếu: driver đọc nhãn + baseline lúc khởi động, giữ bản broadcast trong bộ nhớ, làm mới khi quá
    10–15 phút hoặc version Delta đổi; cấm stream-static join. Ngưỡng `config/gold.yaml` nạp lại cùng chu kỳ.
  - AC: synthetic ① bắt, ② loại, ③ bắt khi ví trung gian có nhãn deposit (T3.3a + T3.0f), ④ đúng; ngưỡng đọc từ config;
    độ trễ p95 ≤ 30s @ replay 100x (đo T3.7); kill job giữa chừng → không alert trùng trong Postgres; đổi version bảng
    nhãn → stream dùng bản mới trong ≤ 15 phút không restart; log/metric chứng minh không đọc bảng tham chiếu mỗi
    micro-batch.
- **T3.2 (B, L): NetFlow Job (Problem 2).** *(phụ thuộc T3.0d)* Sliding event-time window 10p/1p per entity (cùng định
  nghĩa cửa sổ với gold `[start, start+W)`); managed state; đọc thẳng Kafka; output mode update → Postgres
  (`provisional`, cập nhật mỗi bước 1p); bản `final` do batch. Watermark chốt theo độ lệch event-time đo được.
  - AC: synthetic ④ đúng từng cửa sổ; determinism (tốc độ replay khác nhau → output identical); drill kill thành test
    tự động; freshness p95 ≤ 60s sau khi cửa sổ đóng.
- **T4.5 (D, S): Alert dispatcher.** *(phụ thuộc T3.1)* Consumer `alerts.v1` → Telegram + Streamlit (khác kênh với alert
  vận hành T4.4); gửi cập nhật khi alert chuyển `final`/`retracted`; idempotent theo `alert_id`.
  - AC: alert synthetic ① tới Telegram trong SLO; restart dispatcher không gửi trùng.

#### Track C — Nối hai luồng + kiểm chứng toàn hệ

- **T3.3c (C, M): Đối soát provisional → final/retracted + reliability.** *(phụ thuộc T3.1, T3.2 + Track A)* Batch
  recompute từ silver, MERGE `final`/`retracted` vào Postgres + gold (cấm hạ cấp — đã có trong `serve/store.py`);
  reliability % = provisional giữ nguyên khi thành final.
  - AC: reliability % xuất được mỗi lượt đối soát; stream ghi sau batch không đè `final`.
  - Kết quả ✅ phần batch 2026-10-22 (code + test với `provisional` **giả lập** — luồng Real-time ở nhánh
    khác; chưa chạy dữ liệu thật): gold job rút lại dòng `final` vắng trong kết quả mới thành `retracted`
    + lý do (`batch/gold/retract.py`, không xóa dòng); `provisional` chỉ ghi đè `provisional`, `final` ⇄
    `retracted` ghi đè nhau (`serve/store.py`, giữ `alerts.provisional_severity`); bước đối soát
    `batch/gold/reconcile.py` rút `provisional` mồ côi (đã chốt tới `block_time` lớn nhất của silver) +
    reliability % / recall → bảng `reconcile_runs` mỗi lượt. Định nghĩa chi tiết: `gold.md` §2.3. Còn
    lại: chạy với `provisional` thật khi nhánh Real-time (T3.1, T3.2) merge.
- **T3.5a (D, S): Load test local + baseline throughput.** *(phụ thuộc Track B)* Replay `loop` + speed 10x/100x trên stack
  local; đo throughput ceiling (msg/s trước khi lag không hồi phục), độ trễ alert p95 dưới burst, lag hồi phục;
  `maxOffsetsPerTrigger` tuning. Là mốc so sánh cho T3.5 trên K8s.
  - AC: bảng số throughput/latency/lag tại 10x và 100x; Spark UI (input rate vs processing rate) + chuỗi số từ script
    chứng minh burst → tồn đọng hồi phục.
- **T3.3d (C, M): Spark Batch validation + benchmark.** *(phụ thuộc T3.3a–c)* GE toàn diện trên mọi bảng gold; doc
  benchmark trước/sau tối ưu trên các job batch (đối soát, label registry, baseline): partitions, broadcast join, cache,
  AQE, executor memory, ANALYZE → CBO.
  - AC: bảng số trước/sau ≥2 chỉ số cải thiện có chú thích; GE suite chạy trên toàn bộ bảng gold.

> **CP2 (cuối tuần 6):** alert đúng trên synthetic ground truth (① bắt · ② loại · ③④ đúng); benchmark tuning có số; alert
> đi luồng Real-time với p95 đo được ≤ 30s; label registry v2 cho ra alert thật FUND_MM → CEX trên data thật; **toàn bộ luồng
> chạy end-to-end trên local** (checklist `local-run.md` §4: `WS /v3/stream` → listener → Kafka → stream → Postgres /
> `alerts.v1` → dispatcher; `/v3/transfers` → batch ingest → raw/bronze → silver → gold/final); reliability % đo được
> giữa 2 luồng thu thập; load test local có số (T3.5a).

### Phase 4 — K8s + hardening + drill (Tuần 7–8) → CP3

> Đưa luồng đã chốt ở Phase 3 lên K8s, lấy bằng chứng rubric #8 (scaling), #10 (security), #11 (fault tolerance) trên
> cluster. Điểm xuất phát: manifest CP1 ở commit `9dffb0f`. **Không đổi logic ứng dụng** — chỉ đổi cấu hình
> (env/Secret/Service DNS, bảng khác biệt `local-run.md` §6). Observability tích hợp **cuối cùng**, sau K8s.
>
> Thứ tự: **Tuần 7:** T4.0a (D) → T4.0b (B+D) ‖ T3.6 (A+D) ‖ T4.6 (C) · **Tuần 8:** T4.8 (D, đầu tuần) → T3.5 (D) ‖ T4.1
> (D+B) ‖ T4.4 (A) ‖ T4.3 (All) ‖ T4.2 (B+C) ‖ T4.7 (C).

#### Track K8s + hardening

- **T4.0a (D, M): Cluster + stateful trên K8s.** Khôi phục từ `9dffb0f`: `infra/k8s/`, `infra/helm/` (Kafka/MinIO/Postgres
  — chưa cài monitoring), `scripts/cluster-up|down`, `docs/design/infra-ram.md` (`platform/Dockerfile.spark` đã khôi phục ở Phase 3); thêm topic
  `alerts.v1`; đo lại RAM.
  - AC: mọi pod stateful Ready; topic `transfers.v1` (12p) + `alerts.v1`; RAM ghi vào `infra-ram.md`.
- **T4.0b (B+D, M): Ứng dụng lên K8s theo AD9.** *(phụ thuộc T4.0a, CP2)* Deployment listener real-time (1 replica),
  Deployment batch ingest worker (con trỏ + lease trong Postgres, raw zone MinIO — không PVC), `SparkApplication` cho
  alert/netflow stream + silver stream, CronJob batch (gold / đối soát / label registry / baseline / publish), Deployment
  dispatcher; Secrets cho MinIO/Postgres/Telegram; PodMonitor/ServiceMonitor.
  - AC: checklist `local-run.md` §4 pass trên K8s với **cùng kết quả** như local (đếm silver/gold/alerts khớp trên cùng
    window replay); độ trễ alert p95 không tệ hơn local quá 20%.
- **T3.6 (A+D, M): Security & Governance.** RBAC, K8s Secrets (không secret trong git), MinIO bucket policy + SSE, TLS
  in-transit, audit log (bảng + Kafka audit topic), ACL topic `alerts.v1`, role Postgres (stream ghi, Streamlit chỉ đọc).
  Phần không phụ thuộc K8s (MinIO policy, role Postgres, audit log, scan secret) làm sớm trên local được.
  - AC: scan repo không có secret; audit log ghi được event "ai chạy job nào khi nào".
- **T4.8 (D, M): Observability — tích hợp cuối cùng.** *(phụ thuộc T4.0b)* kube-prometheus-stack + Loki + kafka-exporter
  theo pin `versions.md` §6 (values từ `9dffb0f`); PodMonitor/ServiceMonitor cho listener, batch ingest (`sm_ingest_*`,
  backlog block), stream (Spark metrics), dispatcher; dashboard `sm-cp1` (từ `35ab93e`) + panel độ trễ theo chặng (T3.7),
  alert count, executor count, HPA replicas, consumer lag. Không sửa code ứng dụng.
  - AC: Prometheus `up=1` mọi target; dashboard đủ chặng luồng Real-time + luồng Batching; Loki truy vết log 1 alert từ
    listener tới dispatcher; p95 trên Grafana khớp script T3.7.
- **T3.5 (D, M): Autoscaling + load test (AD7).** *(phụ thuộc T4.8)* Stream qua spark-operator (cluster mode); HPA/KEDA
  trên batch ingest worker (tín hiệu backlog block; listener 1 replica); dynamic allocation min 1 / max 3 executors +
  graceful decommission; load test replay `loop` 100x; tuning requests/limits; so với mốc local T3.5a.
  - AC: Grafana chụp được (a) batch ingest replicas tăng (backlog giảm) và (b) executor Spark tăng khi load; lag hồi phục;
    không OOM; kill-executor giữa chừng không mất state; độ trễ alert vẫn ≤ SLO trong burst.
- **T4.1 (D+B, M): Fault tolerance drills + DR.** Pod-kill drill (app + K8s), PVC backup/restore, node drain; DR runbook;
  drill luồng Real-time: kill alert stream giữa burst.
  - AC: kill giữa chừng → không mất không trùng (đếm dedup key); restore drill có video/log; drill luồng Real-time: Postgres
    không alert trùng/mất, độ trễ hồi phục < 2 phút.
- **T4.2 (B+C, M): Serving + Dashboard.** Hot/cold policy (Postgres 30 ngày / Parquet cold — chỉ retention, không nằm
  trên đường alert); Streamlit: alert feed (`provisional/final/retracted`), NetFlow chart, replay control; mục "độ tin cậy
  tín hiệu" sau T4.7.
  - AC: dashboard đọc dữ liệu thật replay; hot/cold chuyển dữ liệu > 30 ngày.
- **T4.3 (All, S): RCA post-mortem.** *(sau T4.8 — cần timeline Grafana/Loki)* Tiêm 1 failure có chủ đích (broker down /
  price API 500 / mất websocket `4503`), viết post-mortem timeline → root cause → action.
  - AC: post-mortem hoàn chỉnh trong `docs/`.
- **T4.4 (A, S): Alert rules vận hành.** *(sau T4.8)* Grafana alert rules (lag, job failure, ingest stall) →
  Telegram/email.
  - AC: test fire 1 rule, nhận notification.

#### Track Bài toán 3 — alpha (điều kiện vào: CP2 đạt; chạy local hoặc K8s đều được)

- **T4.6 (C, S): Thu chuỗi giá chi tiết.** Job định kỳ lấy giá theo phút/giờ cho ETH/WBTC (+ chỉ số thị trường nếu chốt
  Open Question #4) → Delta `gold/prices`. Độc lập với giá daily dùng tính `value_usd`.
  - AC: phủ toàn window (~66 ngày) ở độ phân giải đã chốt; chạy lại không trùng (MERGE token × timestamp); thiếu giá được
    đánh dấu, không điền bằng giá tương lai (tránh look-ahead).
- **T4.7 (C, M): Alpha analysis + sweep ngưỡng + vòng phản hồi.** *(phụ thuộc T4.6, T3.3b)* Join alert `final` × giá:
  hit-rate sau cảnh báo ở các horizon (1h/4h/24h) so với baseline thời điểm ngẫu nhiên; sweep ngưỡng (tĩnh $1M/$5M vs
  z-score). Đầu ra: `gold/alpha` + hit-rate tổng hợp vào Postgres → dashboard (T4.2); báo cáo CSV + markdown → team duyệt
  → `config/gold.yaml` → stream nạp lại (T3.1).
  - AC: hit-rate CSV + markdown kèm baseline + khoảng tin cậy; bảng sweep đo được Success Metric #5; đổi ngưỡng trong
    config → stream áp dụng không restart.

> **CP3 (cuối tuần 8):** drill kill-pod + restore + HPA chạy live trước cả nhóm; pipeline trên K8s cho kết quả khớp local
> (T4.0b); security baseline đạt (T3.6); observability đủ chặng + Loki truy vết (T4.8); bài toán 3 có báo cáo hit-rate +
> sweep ngưỡng (T4.7).

### Phase 5 — Docs + tự chấm (Tuần 9)

- **T5.1 (All, M): Docs hoàn chỉnh + rubric self-assessment.** Kiến trúc cuối, ingestion, streaming (exactly-once trình
  bày đúng là *effectively-once*), storage, scaling study, security/compliance (dữ liệu public, không PII, HA mức config),
  bảng tự chấm 11/11 kèm link artifact.
  - AC: mỗi rubric area có ≥1 link tới code/config/drill/dashboard.

### Phase 6 — Demo (Tuần 10)

- **T6.1 (All, S): Demo video + slide + buffer.** Kịch bản: replay 100x (loop có replay epoch) → alert nổ → Telegram trong
  X giây (panel độ trễ theo chặng T3.7) → HPA scale → Grafana → dashboard. Câu chuyện: luồng chứng minh đúng trên local
  (Phase 3) → cùng luồng trên K8s cho kết quả khớp + scale + chịu lỗi (Phase 4).
  - AC: video ≤ 10 phút, chạy trơn từ script demo.

## Risks and Mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| Heuristic deposit (N=3/T=24h, tạm chọn) chưa được kiểm độ chính xác: 2,534 ví deposit lệch nhiều về Kraken (1,501) / Bitget (946); 1,269 alert thật, 819 từ Wintermute — có thể lẫn dòng tiền vận hành của market maker | High | Có eth-labels thì đối chiếu + sample tay 20 ví; hiệu chỉnh N/T; reliability % (T3.3c); cột `confidence` |
| Thứ tự "hoàn thành từng luồng" dồn Track B vào cuối Phase 3 → CP2 (cần cả hai luồng) bị trễ | High | Track B tái dùng `rules/` (gồm `quality.py`), `prices_daily`, `sink.py`, `serve/store.py` đã có; T3.0s (A) không đụng code batch nên có thể bắt đầu sớm nếu A rảnh; listener có phương án lùi kéo REST ≤ 2s; mốc tuần cần team chốt lại |
| Heuristic deposit address gán nhầm → alert sai | Med | Ngưỡng ≥ N lần chuyển tiếp trong T giờ + cột `confidence`; sample tay; reliability % (T3.3c) phát hiện |
| Owner C ôm T3.3a–d | Med | Cân nhắc chuyển T3.3c cho B sau T3.1, hoặc T3.3d benchmark sang tuần 7 |
| K8s dồn về tuần 7–8 → lỗi tích hợp phát hiện muộn, D quá tải | High | CP1 đã chạy trên kind; manifest giữ ở `9dffb0f`; Phase 4 chỉ đổi cấu hình; Dockerfile + CI build image giữ liên tục; T3.6 chia A+D, T4.0b chia B+D |
| "Chạy được trên local" nhưng lệch trên K8s (DNS, Secret, tài nguyên) | Med | AC T4.0b = cùng kết quả với local trên cùng window; config 12-factor qua env từ đầu |
| Observability dồn về tuần 8 → debug mù hơn, bằng chứng rubric #7/#8 dồn 1 tuần, D quá tải | High | Code đã expose metrics + log có cấu trúc + Spark UI + script p50/p95 (T3.7); values + dashboard có sẵn từ CP1; chia T4.4 cho A, T4.1 cho D+B; kẹt thì Loki để sau |
| Bài toán 3 dồn về tuần 7–8 → thiếu thời gian hoặc ít alert thật | Med | Điều kiện vào = CP2 (registry v2 đã cho alert thật); T4.6 làm từ tuần 7; kẹt thì hit-rate 1 horizon (1h) + sweep 2 ngưỡng |
| Image upstream biến mất (đã xảy ra: `minio/minio`) | Med | Pin cả catalog `bitnamilegacy`; ghi lý do mọi lần đổi pin vào `versions.md` + changelog |
| Infra yak-shaving nuốt tuần | High | AD6 freeze; chỉ cắt artifact, không thêm infra |
| Etherscan rate limit / API đổi | Med | Pace + tenacity; bronze immutable nên chỉ scrape 1 lần |
| Exactly-once bị hỏi xoáy | Med | Trình bày đúng effectively-once + demo drill (kill -9 đã có test) |
| Mock server chết giữa load test/demo | Med | Ingest retry + circuit breaker tự hồi phục; chạy cùng máy với cluster |

## Open Questions

1. "Multiple diverse sources" có tính synthetic là một nguồn? Nếu không → +1 API thương mại (+2 ngày).
2. Chấm bằng repo + video hay demo trực tiếp?
3. Tiêu chí "tín hiệu đủ giá trị" của alpha analysis — quyết định tại CP3 khi có hit-rate (T4.7).
4. **(nghiệp vụ)** Stablecoin nạp sàn có tính là "xả hàng" không? Rule hiện coi 10M USDT như 10M ETH, nhưng ngành thường
   đọc stablecoin vào sàn là **sức mua**. Lựa chọn: (a) giữ nguyên; (b) chỉ ETH/WBTC là tín hiệu xả; (c) giữ cả hai, gắn
   nhãn hướng theo token. Đổi = sửa `BUSINESS.md` → cần cả team quyết.
5. Gỡ `/v1/*` khỏi simulator (contract v3.2) — điều kiện "T3.0b verified" đã đạt 2026-10-15; cần 4 owner duyệt.
6. Đổi image MinIO local sang `bitnamilegacy` (chạm AD6, 2026-10-15) — cần team xác nhận.
7. Mốc tuần cho thứ tự "hoàn thành từng luồng" (Track A → B → C) — cần team chốt lại để giữ CP2 cuối tuần 6.
