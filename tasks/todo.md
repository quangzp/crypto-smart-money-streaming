# Todo — Smart Money Data Platform

> Task list chạy hàng ngày. Chi tiết AC/verification: `tasks/plan.md`. Owner: A = Data Simulator · B = Streaming · C = Batch & Storage · D = Platform & Serving.
> Bắt đầu từ T1.1 + T1.2 (chặn mọi task khác).

## Tuần 1 — Nền tảng chung

- [x] T1.1 (All) Repo bootstrap: monorepo 2 module (`simulator/` Bài 1 · `platform/` Bài 2, 2 image riêng) + `contracts/` + `infra/` + pytest + ruff + CI + compose.dev profiles
- [x] T1.2 (All) Boundary contract → code: pydantic `Transfer` v1 + golden fixtures  ⛔ blocker (code: `platform/src/smplatform/contracts/`, fixtures: `platform/tests/fixtures/transfer_v1/`) · **v2.0: biên giới đổi sang Data API tự định nghĩa (`boundary-contract.md`), fixtures biên giới: `simulator/tests/fixtures/data_api_v1/`**
- [x] T1.3 (A) Seed list từ eth-labels → `config/seed_addresses.yaml` (170 ví: FUND_MM 78 · CEX 88 · OTHER 4; Binance 13/Coinbase 18/OKX 10/Bybit 8) (code: `scripts/build_seed_addresses.py`, test: `tests/test_seed_addresses.py`)
- [x] T1.4 (D) Cluster kind/k3d + Helm (Kafka/MinIO/Postgres) + topics + kiểm chứng RAM (kind v0.33 + node v1.34.0; manifests: `infra/k8s/`, values: `infra/helm/`, scripts: `scripts/cluster-up.ps1|.sh`; images pinned `bitnamilegacy` — chi tiết + số RAM: `docs/design/infra-ram.md`)
- [x] T1.5 (B) Synthetic Generator v0: 4 kịch bản + expected outputs (deterministic) — lõi scenario có sẵn từ T2.2 (`simulator/src/simulator/seeding/scenarios.py`); thêm stream export JSONL + `--stream-out` (code: `simulator/src/simulator/seeding/writer.py`, `cli.py`), golden fixtures dùng chung seed=42 (files: `tests/fixtures/synthetic_v1/stream.jsonl` + `expected_outputs.json`, regenerate: `python scripts/build_synthetic_fixtures.py`), tests: `simulator/tests/test_generator_export.py` · smoke verify 17/17 PASS; **pytest/ruff chưa chạy được trên máy — venv hỏng (shebang trỏ path cũ), cần `apt install python3.14-venv` rồi tạo lại `.venv` + `pip install -e "./simulator[dev]" -e "./platform[dev]"`, sau đó chạy full pytest**
- [ ] T1.6 (C) Bronze Delta/MinIO: schema + read/write + time travel
- [ ] T1.7 (D) Pin version toàn bộ (helm chart, image, spark) → ghi vào `docs/design/versions.md` · **INFRA FREEZE từ đầu tuần 2**

## Tuần 2–3 → CP1

- [x] T2.1 (A+B) Backfill CLI (Bài 1 → SQLite): resume watermark `backfill_progress` + raw nén zlib (code: `simulator/src/simulator/backfill/`) + Ingestion poller (Bài 2 → gate → raw zone + bronze → Kafka, join giá) — pace 5 req/s, resume · **phần A code xong, chưa chạy test theo yêu cầu — chạy `pytest` trước CP** · phần B chưa làm
- [x] T2.2 (A) Mock Data API server + virtual clock (khung có sẵn) + **synthetic seeding 4 kịch bản** (code: `simulator/src/simulator/seeding/`, DB schema v2: `simulator/src/simulator/db.py`) · non-seed address → 422 (decision D1, cần team confirm theo contract §8) · **chưa chạy test theo yêu cầu — chạy `pytest` trước CP** · deadline cứng cuối tuần 2
- [ ] T2.3 (B) Stream skeleton: SS consumer + checkpoint MinIO + test kill -9
- [ ] T2.4 (C) Silver → Gold + GE validation vào CI
- [ ] T2.5 (D) kube-prometheus-stack + Loki + Grafana skeleton + CI pytest/GE

### ✅ Checkpoint 1 (cuối tuần 3)
- [ ] Synthetic + replay thật chảy end-to-end trên K8s (nguồn → Kafka → stream → gold)
- [ ] Grafana thấy dòng chảy; cả team review

## Tuần 4–6 → CP2

- [ ] T3.1 (B) Alert Job (Problem 1) + Label Registry + loại chuyển nội bộ
- [ ] T3.2 (B) NetFlow Job (Problem 2) + determinism test + recovery drill tự động
- [ ] T3.3 (C) Spark Batch: validation + alpha hit-rate + sweep + benchmark tuning trước/sau
- [ ] T3.4 (A) Late-arriving policy + DLQ inspect/replay tool
- [ ] T3.5 (D) HPA + load test (replay 100x loop) + resource tuning
- [ ] T3.6 (D) RBAC + Secrets + MinIO policy + TLS + audit log

### ✅ Checkpoint 2 (cuối tuần 6)
- [ ] Alert đúng trên synthetic ground truth (① bắt · ② loại · ③④ đúng)
- [ ] Benchmark tuning có số trước/sau; HPA scale thật; security baseline đạt

## Tuần 7–8 → CP3

- [ ] T4.1 (D) Drills: pod-kill (app + K8s), PVC backup/restore, node drain + DR runbook
- [ ] T4.2 (B+C) Hot/cold policy (Postgres 30 ngày / Parquet cold) + Streamlit dashboard
- [ ] T4.3 (All) RCA post-mortem từ failure tiêm có chủ đích
- [ ] T4.4 (D) Grafana alert rules → Telegram/email

### ✅ Checkpoint 3 (cuối tuần 8)
- [ ] Kill-pod + restore + HPA chạy live trước cả team

## Tuần 9 — Docs + tự chấm

- [ ] T5.1 (All) Docs cuối: kiến trúc, ingestion, streaming (effectively-once nói đúng tên), storage, scaling study, compliance + **bảng tự chấm 11/11 rubric kèm link artifact**

## Tuần 10 — Demo

- [ ] T6.1 (All) Demo video ≤10 phút + slide + buffer: replay 100x → alert → HPA → Grafana → dashboard

## Quy ước

- Mỗi task xong: tick ở đây + 1 commit/mô tả rõ trong PR referencing task ID.
- Task mới phát sinh: bổ sung vào file này, không sửa `plan.md` trừ khi đổi phạm vi lớn (hỏi cả team).
- Trễ task chặn checkpoint: nêu tại CP review, quyết định cắt/đẩy theo ưu tiên rubric.
