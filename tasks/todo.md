# Todo — Smart Money Data Platform

> Trạng thái hằng ngày. Spec (owner, phụ thuộc, AC): `tasks/plan.md` · lịch sử + verify chi tiết: `tasks/changelog.md`.
> Owner: A = Data Simulator · B = Streaming · C = Batch & Storage · D = Platform & Serving.
> Ký hiệu: `[x]` xong · `[~]` đang làm · `[ ]` chưa làm. Mỗi dòng: task · owner · kết quả ngắn · ngày · commit.

## Đang làm / tiếp theo

- **Thứ tự Phase 3 (chốt 2026-10-15):** Track A (Batching) → Track B (Real-time) → Track C (nối hai luồng).
- **Quyết định test dữ liệu thật (2026-10-17):** từng task KHÔNG chạy trên dữ liệu thật khi xong (đủ code + test/synthetic). Kế hoạch test dữ liệu thật cho mọi task làm một lần sau khi xong toàn bộ luồng, trước khi tích hợp K8s (Phase 4).
- **Chia nhánh (2026-10-22):** nhánh `feature/architect` chỉ code phần **batch**; luồng Real-time (Track B) do nhánh khác làm.
- **Tiếp theo (nhánh này):** T3.3c phần batch xong (2026-10-22); còn T3.3d (GE toàn bộ gold + benchmark job batch), rồi T4.6 → T4.7 (alpha).

## Phase 1 — Nền tảng chung ✅

- [x] T1.1 (All) Repo bootstrap — monorepo `simulator/` + `platform/`, pytest, ruff, CI, compose
- [x] T1.2 (All) Boundary contract → `Transfer` v1 + golden fixtures — 2026-10-10
- [x] T1.3 (A) Seed list từ eth-labels → `config/seed_addresses.yaml` (170 ví; v2 = 50 ví từ 2026-10-13)
- [x] T1.4 (D) Cluster kind + Helm + topics + đo RAM — 2026-09-28 (gỡ khỏi repo, khôi phục ở T4.0a)
- [x] T1.5 (B) Synthetic Generator 4 kịch bản — 2026-10-09
- [x] T1.6 (C) Bronze Delta/MinIO + time travel — 2026-10-10
- [x] T1.7 (D) Pin version → `docs/design/versions.md`, infra freeze từ tuần 2

## Phase 2 — Dữ liệu chảy end-to-end → CP1 ✅

- [x] T2.1 (A+B) Backfill + ingestion — 119,473 transfers, ~66 ngày, 50/50 ví có data — 2026-10-13
- [x] T2.2 (A) Mock server + virtual clock — 49,942 events/s @100x — 2026-10-10
- [x] T2.3 (B) Stream skeleton + test kill -9 — 2026-10-13
- [x] T2.3a (A) Fix ruff simulator + pin ruff 0.14.8 — 2026-10-13
- [x] T2.4 (C) Silver → Gold + GE trong CI — 2026-10-13
- [x] T2.5 (D) Observability skeleton + CI — 2026-10-13 (hạ tầng gỡ, tích hợp lại ở T4.8)
- [x] **CP1** — pipeline end-to-end trên K8s, `g_alerts` có 2 alert (đính chính 2026-10-16: là synthetic ①④, không phải alert thật), Grafana thấy dòng chảy — 2026-10-14

## Phase 3 — Luồng dữ liệu đúng + nghiệp vụ, LOCAL → CP2

### Track A — Batching

- [x] T3.0 (A) Mock REST v3 + replay epoch + `block_time` synthetic thật + một nguồn đáp án — 2026-10-15 · `f502e74`, `8015688`
- [x] T3.0b (D) Batch ingest `/v3` → raw + bronze, con trỏ + lease Postgres — superset poller cũ (+3,503), kill -9 → dải làm lại — 2026-10-15 · `6a42ad7`, `8ee5fd7`, `1ed2281`
- [x] T3.0e (B) Silver suy ra từ bronze — rebuild identical — 2026-10-15 · `c71ea68` (+ gold → Postgres `final` · `287e26d`, fix netflow · `1eda5d6`)
- [x] T3.0g (D+B) Bỏ quality gate ở ingest: raw → bronze v2 → silver (kiểm tra + giá ở silver), `rules/quality.py` + `prices_daily` — 2026-10-16
- [x] T3.0f (A) Synthetic ③ — ví trung gian không nhãn, 4 lần nhận + chuyển tiếp vào Binance trước khi quỹ chuyển $5M — 2026-10-15
- [x] T3.3a (C) Label registry v2 (seed + nhãn tay + deposit address, SCD2, N=3/T=24h) — **1,269 alert thật** FUND_MM → CEX ≥ $1M (trước = 0); ③ synthetic = CRITICAL; chưa kiểm được "sample 20 deposit đúng sàn" (chưa có nguồn nhãn thật) — 2026-10-15
- [x] T3.3b (C) Baseline z-score (g_baseline median/MAD per entity x gio, z_score vao g_alerts, GE suite) — chạy dữ liệu thật hoãn tới bước test toàn luồng — 2026-10-17 · `946e628`
- [x] T3.4 (A) Late-arriving + cảnh báo tỉ lệ quarantine — `rules/quarantine_monitor.py` + `report_batch` ở silver sink, ngưỡng `config/gold.yaml` mục `quality`; chạy dữ liệu thật hoãn tới bước test toàn luồng — 2026-10-17

### Track B — Real-time

- [ ] T3.0s (A) Kênh đẩy `WS /v3/stream` + test parity
- [ ] T3.0d (B) Listener real-time `WS /v3/stream` → Kafka (chỉ chuyển tiếp, không gate)
- [ ] T3.7 (D) Đo độ trễ theo chặng + `docs/design/slo.md`
- [ ] T3.1 (B) Alert Job → Postgres `provisional` + `alerts.v1` (code ở `smplatform/realtime/`)
- [ ] T3.2 (B) NetFlow Job → Postgres `provisional`
- [ ] T4.5 (D) Alert dispatcher `alerts.v1` → Telegram + Streamlit

### Track C — Nối hai luồng + kiểm chứng toàn hệ

- [~] T3.3c (C) Đối soát provisional → final/retracted + reliability % — **phần batch xong** 2026-10-22 (gold rút lại + lý do, cấm hạ cấp, `batch/gold/reconcile.py` → `reconcile_runs`; test với `provisional` giả lập); chờ `provisional` thật từ nhánh Real-time
- [ ] T3.5a (D) Load test local 10x/100x
- [ ] T3.3d (C) GE trên toàn bộ gold + benchmark trước/sau

### Checkpoint 2

- [ ] Alert đúng trên synthetic ground truth (① bắt · ② loại · ③④ đúng) — *luồng Batching đã đạt ①②③④ (2026-10-15); luồng Real-time chưa có*
- [ ] Benchmark tuning có số trước/sau (T3.3d)
- [ ] Alert đi luồng Real-time, p95 ≤ 30s; alert thật FUND_MM → CEX nhờ registry v2 — *phần registry đạt ở luồng Batching (1,269 alert thật)*
- [ ] Toàn bộ luồng end-to-end trên local (`local-run.md` §4) — *luồng Batching đã chạy (2026-10-15)*; reliability % giữa 2 luồng; load test local có số

### Việc lẻ đang mở

- [ ] Quyết Open Question #4 (stablecoin nạp sàn có tính "xả hàng"?) — cả team
- [ ] Duyệt gỡ `/v1/*` (contract v3.2) — 4 owner (điều kiện T3.0b verified đã đạt)
- [ ] Xác nhận đổi image MinIO local sang `bitnamilegacy` (AD6) — team
- [ ] Chốt mốc tuần cho thứ tự Track A → B → C — team
- [x] Spark `s3a` chạy được — job Spark trong container `spark-job` (Java 17, `platform/Dockerfile.spark`) — 2026-10-15

## Phase 4 — K8s + hardening + drill → CP3

### Track K8s + hardening

- [ ] T4.0a (D) Cluster + stateful trên K8s (khôi phục `9dffb0f`, thêm `alerts.v1`, đo RAM)
- [ ] T4.0b (B+D) Ứng dụng lên K8s theo AD9 — kết quả khớp local
- [ ] T3.6 (A+D) RBAC + Secrets + MinIO policy + TLS + audit log
- [ ] T4.8 (D) Observability (kube-prometheus-stack + Loki + kafka-exporter) — sau K8s
- [ ] T3.5 (D) HPA/KEDA batch ingest worker + dynamic allocation + load test
- [ ] T4.1 (D+B) Drills + DR runbook
- [ ] T4.2 (B+C) Hot/cold + Streamlit dashboard
- [ ] T4.3 (All) RCA post-mortem — sau T4.8
- [ ] T4.4 (A) Grafana alert rules → Telegram/email — sau T4.8

### Track Bài toán 3 — alpha (sau CP2)

- [ ] T4.6 (C) Thu chuỗi giá theo phút/giờ → `gold/prices`
- [ ] T4.7 (C) Alpha: hit-rate + sweep ngưỡng → `gold/alpha` + báo cáo → `config/gold.yaml`

### Checkpoint 3

- [ ] Kill-pod + restore + HPA chạy live trước cả team
- [ ] Pipeline trên K8s cho kết quả khớp local; security baseline đạt
- [ ] Observability đủ chặng + Loki truy vết (T4.8)
- [ ] Bài toán 3: báo cáo hit-rate + sweep ngưỡng

## Phase 5 — Docs + tự chấm

- [ ] T5.1 (All) Docs cuối + bảng tự chấm 11/11 kèm link artifact

## Phase 6 — Demo

- [ ] T6.1 (All) Demo video ≤ 10 phút + slide + buffer

## Quy ước

- Task xong: tick ở đây (ngày + commit) + 1 commit mô tả rõ, nhắc task ID. Ghi chú verify dài → `tasks/changelog.md` §4.
- Task mới phát sinh: thêm vào đúng track ở đây và ở `plan.md` (kèm owner, phụ thuộc, AC).
- Đổi phạm vi, AC, kiến trúc hay thứ tự lớn: sửa `plan.md` sau khi cả team đồng ý + ghi một dòng vào `tasks/changelog.md` §1.
- Trễ task chặn checkpoint: nêu tại CP review, quyết định cắt/đẩy theo ưu tiên rubric.
