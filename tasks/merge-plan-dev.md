# Kế hoạch gộp code vào nhánh `dev`

> Ngày lập: 2026-11-12. Trạng thái: **nháp, chờ nhóm chốt các quyết định ở §2**.
> Số liệu bên dưới lấy từ `git merge-tree` (gộp thử, không ghi gì vào repo) trên các nhánh `origin/*` tại ngày lập.

## 0. Quyết định đã chốt (2026-11-12, Quang)

| # | Chốt |
|---|---|
| Phạm vi | Lần này chỉ gộp `dev_manh` + `feature/architect`. Ba nhánh phụ chủ nhánh tự gộp sau |
| Cách làm | Gộp + kiểm tra trên nhánh local `merge/architect-into-dev`, **không push**; Quang tự push/mở PR. Tag `pre-merge/*` chỉ local |
| Nhóm | Mạnh đồng ý; tạm dừng push lên `dev_manh`, `feature/architect` trong lúc gộp |
| Kiểu gộp | **Tách `smbatch` trước** (`platform/` của batch → `batch/`, package `smbatch`), rồi mới merge. Code của Mạnh giữ ở `platform/` (`smplatform`) |
| Delta | Batch dùng tiền tố `lake/batch/...`; streaming giữ nguyên |
| Simulator | Giữ bố cục của Mạnh, port v3 vào; entrypoint `python -m simulator.server` |
| Data API | Giữ cả v1 và v3 |
| Seed | Lấy `config/seed_addresses.yaml` của Mạnh, bỏ bản v2 census |
| Thư viện | `delta-spark==3.3.2`, `deltalake>=1.0,<2`, chỉ `confluent-kafka`, `ruff==0.14.8` |
| Kafka cũ của batch | Gỡ `ingest/sink.py`, `contracts/`, test Transfer v1, `kafka-python` |
| K8s | Lấy toàn bộ của Mạnh |
| Linh tinh | Xoá `simulator/simulator.storage.sqlite` khỏi repo; giữ cả `Doc/` và `docs/design/`; được chạy Docker để test, không chạy dữ liệu thật |

Mục §2 dưới đây là bản đề xuất ban đầu, giữ lại để tham khảo; chỗ nào khác §0 thì theo §0.

## 0b. Đã thực hiện (2026-11-12, local, chưa push)

Nhánh local (chưa push):

| Nhánh | Nội dung |
|---|---|
| `refactor/smbatch` (từ `feature/architect`) | 2 commit: (1) chỉ `git mv` `platform/` → `batch/`, `smplatform` → `smbatch`, làm phẳng `batch/*`, gỡ Kafka sink + `contracts/` + test Transfer v1; (2) đổi import, `pyproject`/Dockerfile/`compose.batch.yml`/`.github/workflows/batch.yml` riêng, Delta dưới `lakehouse/lake/batch/`, `delta-spark==3.3.2`, docs + changelog |
| `merge/architect-into-dev` (từ `origin/dev`) | fast-forward `dev_manh`, rồi merge `refactor/smbatch` với `merge.directoryRenames=false` (không cho git dời file mới của `dev_manh` vào `batch/`) |
| tag `pre-merge/{dev,dev_manh,architect}` | điểm lùi về, chỉ local |

Cách resolve:

- `platform/`, `infra/`, `scripts/cluster-*`, `scripts/ram-report.ps1`, `docs/design/infra-ram.md`: lấy nguyên bản `dev_manh`.
  `platform/` sau merge giống hệt `dev_manh`, trừ 1 dòng trống ở `processing/common/gold.py` do `ruff format` (CI pin 0.14.8).
- `batch/`: giống hệt `refactor/smbatch`.
- Simulator: giữ bố cục `dev_manh`; thêm `server/v3.py`, route v3, khoá DB, replay epoch; `/v1/transfers` giữ cách
  phân trang của `dev_manh` (trang trọn block, `next_cursor` = block kế tiếp) vì poller dùng. `server/run.py` gộp
  vào `server/__main__.py` (nhận cả cờ `--db/--host/--data-port/--control-port` lẫn env `SIM_*`). Backfill giữ resume
  `done + 1` của `dev_manh`, thêm `upsert_seed_addresses`. Seeding lấy bản `feature/architect` (time anchor, export).
- `config/seed_addresses.yaml` lấy bản `dev_manh`; **`config/synthetic_stream.jsonl` sinh lại** từ seed này (cùng seed
  42, start block, time anchor) — vai trò ví trong kịch bản synthetic đổi theo. `simulator.db` local cần seed lại
  synthetic trước lần chạy dữ liệu thật.
- Compose: giữ Kafka/Redis/Cassandra của `dev_manh`; thêm `minio-init` (bucket `lakehouse`), MinIO `bitnamilegacy`
  (image `minio/minio` upstream đã gỡ), `POSTGRES_PORT`. Sửa healthcheck Kafka mà git tự gộp sai (`kafka:19092` →
  `localhost:9092`).
- CI: `ci.yml` của `dev_manh` (lint, simulator, platform, web, docker) + `batch.yml` mới.
- `docs/design/versions.md`: bản `dev_manh` + phụ lục pin của luồng Batching. README viết lại cho cả hai luồng.
- Xoá `simulator/simulator.storage.sqlite` khỏi repo, thêm `*.sqlite` vào `.gitignore`.

Kiểm chứng trên `merge/architect-into-dev` (Windows, Python 3.12, Java 11 host, Docker 27.2):

| Hạng mục | Kết quả |
|---|---|
| `ruff check .` / `ruff format --check .` (0.14.8) | sạch |
| `simulator/` pytest | xanh toàn bộ |
| `batch/` pytest (Spark + Postgres + MinIO thật) | **133 passed, 0 skipped** (52 phút) |
| `platform/` pytest | 60 passed, **5 failed** — đều ở `test_gold_spark.py`, Spark không tìm thấy Delta. Thư mục `platform/` gần như giống hệt `dev_manh` nên khả năng cao đây là lỗi môi trường máy chứ không do gộp; **chưa chạy đối chứng trên `dev_manh`** |
| `docker build` `batch/Dockerfile`, `batch/Dockerfile.spark`, `platform/Dockerfile` | build được; image batch in `smbatch image ok`, image Spark in Java 17 + `spark image ok 3.5.9`; image platform cần Cassandra để chạy |
| Chạy dữ liệu thật | chưa (theo thoả thuận) |

Còn lại: push + PR (Quang); `gold.reconcile` vẫn import pyspark dù runbook ghi chạy trên host (có từ trước, chưa sửa); B5 (dọn sau merge).

## 1. Hiện trạng

| Nhánh | Dựa trên | Commit riêng | Nội dung chính |
|---|---|---|---|
| `dev` (= `main`) | — | 0 | Đứng yên ở `a0ab7c7` (merge PR #4, 05/10) |
| `dev_manh` | `a0ab7c7` | 7 | Lambda trên K8s: Kafka → Spark streaming, batch thu gọn (wallets, analytics), Cassandra + Redis, Metrics API, web React, Helm/kustomize/kind/GKE, Airflow, 11 drill. Package bố cục `core/ infra/ ingestion/ processing/ serving/` |
| `feature/architect` | `a0ab7c7` | 46 | Luồng Batching: Data API **v3**, batch ingest → raw zone → bronze → silver → gold (Delta), giá ngày, label registry SCD2, baseline z-score, gold rút lại + đối soát, Postgres serving, GE. Package bố cục `batch/ ingest/ rules/ serve/` |
| `origin/dungnd` | `dev_manh` @ `21872d8` | 1 | Cảnh báo Telegram (`notification/telegram.py`) |
| `origin/feature/discord_bot` | `dev_manh` @ `21872d8` | 1 | Cảnh báo Discord (`processing/streaming/alert_relay.py`) |
| `origin/feature/multi_chain` | `dev_manh` @ `42a5a90` | 1 | Simulator đa chuỗi (`chains.py`, BSC seed, sửa backfill/storage) |

Ba nhánh phụ đều mọc từ `dev_manh` → **`dev_manh` là gốc chung**, `feature/architect` là nhánh lệch duy nhất.

### Kết quả gộp thử

| Cặp | Conflict | File |
|---|---|---|
| `dev_manh` → `dev` | 0 | fast-forward |
| `dungnd` + `discord_bot` | 1 | `scripts/local-streaming.sh` (còn `pipeline.py`, compose, `kafka-topics.yaml` tự gộp được — phải kiểm tra lại logic) |
| `dev_manh` + `multi_chain` | 2 | `README.md`, `simulator/server/app.py` |
| `dev_manh` + `feature/architect` | **26** | xem dưới |

26 conflict khi gộp `feature/architect`:

- **Simulator (13):** `backfill/{cli,etherscan}.py`, `seeding/{cli,scenarios,writer}.py`, `server/{app,clock}.py`,
  `storage/sqlite.py`, `scripts/loadtest_data_api.py`, `tests/test_{backfill_progress,clock,seed_addresses,server}.py`.
  Nguyên nhân: `dev_manh` dời `db.py → storage/sqlite.py`, `clock.py → server/clock.py`; `feature/architect` sửa nội
  dung các file đó (v3, block_time thật, replay epoch, synthetic).
- **Gốc repo / config (7):** `.gitignore`, `.dockerignore`, `README.md`, `docker-compose.dev.yml`,
  `config/seed_addresses.yaml`, `docs/design/versions.md` (add/add), `platform/pyproject.toml`.
- **Platform (3):** `platform/tests/conftest.py` (add/add); `batch/__init__.py`, `contracts/__init__.py`
  (modify/delete — `dev_manh` xoá, `feature/architect` sửa).
- **Hạ tầng (3):** `infra/k8s/02-limitrange.yaml` (rename/delete), `scripts/cluster-{up,down}.sh` (modify/delete).

**Không conflict về chữ nhưng sẽ hỏng khi chạy** (git không báo):

1. Code hai bên nằm cạnh nhau trong cùng `smplatform`: `ingest/` cạnh `ingestion/`, `serve/` cạnh `serving/`,
   `rules/` cạnh `core/`, `batch/` cạnh `processing/batch/`. Không đè nhau, nhưng trùng chức năng.
2. `ingest/__init__.py` và `serve/__init__.py` **biến mất** sau merge: `dev_manh` đã "rename" chúng thành
   `infra/__init__.py`, `infra/clients/__init__.py`. Phải tạo lại.
3. **Trùng đường dẫn bảng Delta, khác schema:** cả hai cùng ghi `bronze/transfers`, `silver/transfers`, và có
   `gold/alerts`. Kiến trúc `dev_manh` (Doc/ARCHITECTURE.md §4) yêu cầu **mỗi bảng Delta đúng 1 job ghi** → chạy
   chung một `LAKE` root sẽ hỏng dữ liệu.
4. Lệch phiên bản thư viện trong `platform/pyproject.toml`: `delta-spark==3.3.2` vs `>=3.2,<3.3`; `deltalake>=0.25`
   vs `>=1.0,<2`; `confluent-kafka` vs `kafka-python`; `ruff>=0.8` vs `ruff==0.14.8`.

## 2. Quyết định nhóm phải chốt trước (kèm khuyến nghị)

| # | Câu hỏi | Khuyến nghị | Lý do |
|---|---|---|---|
| Q1 | Gộp kiểu nào? | **`git merge` thật**, để code hai bên đứng cạnh nhau trong `smplatform`; đổi bố cục ở bước dọn (§3 B5) | Gộp thử cho thấy module không đè nhau; giữ được lịch sử 46 commit; commit merge dễ review hơn khi không kèm đổi tên hàng loạt. Kế hoạch tách `batch/` + `smbatch` (soạn 22/10) **bỏ**, vì `dev` sẽ theo bố cục `dev_manh` và 3 nhánh phụ đã dựa vào đó |
| Q2 | Lớp phục vụ: Cassandra hay Postgres? | **Cassandra** cho số liệu phục vụ API/web; Postgres giữ metadata (Hive, Airflow, con trỏ ingest, `reconcile_runs`) | API, web, Helm đều đã dựng trên Cassandra. Cần thêm `signal_state` (provisional/final/retracted) vào bảng Cassandra để giữ logic rút lại/đối soát của `feature/architect` |
| Q3 | Data API v1 hay v3? | **Giữ cả hai** (v3 là bổ sung) | Simulator của `feature/architect` vẫn phục vụ v1; poller của `dev_manh` dùng v1; batch ingest cần v3 |
| Q4 | Nguồn của luồng batch? | Batch ingest v3 (`feature/architect`) là nguồn chính thức của luồng batch; bronze từ Kafka (`dev_manh`) là của luồng nhanh | Đúng Lambda: batch tính lại từ dữ liệu gốc, không phụ thuộc stream |
| Q5 | Bảng Delta trùng tên (§1 điểm 3)? | Tách tiền tố: luồng nhanh `lake/stream/...`, luồng batch `lake/batch/...` (hoặc đổi tên bảng), mỗi bảng 1 job ghi | Giữ quy tắc 1 writer/bảng |
| Q6 | Phiên bản thư viện? | `delta-spark==3.3.2` + jar tương ứng, `deltalake>=1.0,<2`, chỉ `confluent-kafka` (gỡ `ingest/sink.py` + `kafka-python` của batch), `ruff==0.14.8`, GE ở extra `gold` | Theo bản mới hơn; sink Kafka cũ là phần Real-time, `dev_manh` đã có bản riêng |
| Q7 | Thứ tự & người làm | Như §3; mỗi bước do chủ nhánh đó resolve | Người viết code hiểu conflict nhất |

## 3. Các bước

### B0. Chuẩn bị (cả nhóm)
- Chốt Q1–Q7, ghi vào `tasks/changelog.md`.
- Gắn tag lưu vết trước khi gộp: `pre-merge/dev_manh`, `pre-merge/architect`, `pre-merge/dungnd`,
  `pre-merge/discord_bot`, `pre-merge/multi_chain`.
- Tạm dừng push lên `dev_manh` và `feature/architect` trong lúc gộp (dự kiến 1–2 ngày).
- Bật branch protection cho `dev`: chỉ vào qua PR, CI phải xanh.

### B1. `dev_manh` → `dev` (Mạnh)
- PR `dev_manh` → `dev`. Fast-forward, 0 conflict.
- Trước khi merge: CI xanh; bỏ khỏi repo `simulator/simulator.storage.sqlite` (file DB 77 KB bị commit nhầm?) nếu
  không cố ý.

### B2. Ba nhánh phụ → `dev` (chủ từng nhánh)
Thứ tự đề xuất, mỗi nhánh một PR, merge `dev` mới nhất vào nhánh trước khi mở PR:
1. `dungnd` (Telegram) — sạch.
2. `feature/discord_bot` — resolve `scripts/local-streaming.sh`; kiểm tra `pipeline.py` sau khi tự gộp vẫn gửi
   được cả Telegram lẫn Discord (cân nhắc gom về một `notification/` chung).
3. `feature/multi_chain` — resolve `README.md`, `simulator/server/app.py`.

Nhánh nào chưa sẵn sàng thì bỏ qua, tự merge `dev` vào sau; không chặn B3.

### B3. `feature/architect` → `dev` (Quang, Mạnh review phía platform)
Làm trên nhánh tích hợp: `git switch -c merge/architect-into-dev origin/dev` rồi
`git merge --no-ff feature/architect`. Resolve theo nhóm, mỗi nhóm kiểm tra test rồi mới sang nhóm sau:

| Nhóm | Cách resolve |
|---|---|
| Simulator (13 file) | **Giữ bố cục `dev_manh`/`multi_chain`** (`storage/sqlite.py`, `server/clock.py`, `server/__main__.py`, `chains.py`), port phần của `feature/architect` vào: `server/v3.py` + route v3 trong `app.py`, block_time thật + replay epoch trong `clock.py`, thay đổi schema trong `sqlite.py`, synthetic trong `seeding/*`. Gộp `server/run.py` với `server/__main__.py` thành một entrypoint. Giữ hết test hai bên + `test_server_v3.py`, `fixtures/data_api_v3/` |
| `config/seed_addresses.yaml` | So format hai bản trước. Giữ bản census của `feature/architect` làm gốc, thêm địa chỉ mới của `dev_manh` (+ `cex_hot_wallets.txt`); sinh lại bằng `build_seed_addresses.py` nếu được. Test `test_seed_addresses.py` phải xanh |
| `docker-compose.dev.yml` | Hợp dịch vụ: kafka, kafka-init, minio, minio-init, postgres, redis, cassandra, cassandra-init, `spark-job` (profile `jobs`). Thống nhất cổng, tên biến môi trường, volume |
| `.gitignore`, `.dockerignore`, `README.md` | Hợp nội dung; README viết lại phần chạy local cho cả hai luồng |
| `docs/design/versions.md` | Gộp bảng, lấy phiên bản theo Q6 |
| `platform/pyproject.toml` | Hợp dependency theo Q6; giữ extra `ingest/serve/spark/dev` của `dev_manh`, thêm `gold`, `psycopg[binary]` |
| `platform/tests/conftest.py` | Gộp fixture hai bên |
| `batch/__init__.py`, `contracts/__init__.py` | Giữ bản `feature/architect` (code batch còn import) — xoá ở B5 |
| `infra/k8s/*`, `scripts/cluster-{up,down}.sh` | Lấy bản `dev_manh` (K8s của `feature/architect` đã gỡ, dự định khôi phục ở Phase 4 → nay dùng của `dev_manh`) |
| Lỗi ngầm | Tạo lại `ingest/__init__.py`, `serve/__init__.py`; gỡ `ingest/sink.py` + test Transfer v1 trùng (Q6); đổi đường dẫn Delta theo Q5 |
| `.github/workflows/ci.yml` | Tự gộp được, nhưng kiểm tra chạy đủ: lint, test simulator, test platform (cần Postgres + MinIO cho test batch) |
| Docs | Giữ cả `docs/design/*` + `tasks/*` (của `feature/architect`) và `Doc/*` (của `dev_manh`); gộp ở B5 |

Mở PR `merge/architect-into-dev` → `dev`. Reviewer: Mạnh (platform/infra), Dũng (streaming), chủ `multi_chain` (simulator).

### B4. Kiểm chứng trên nhánh tích hợp (trước khi merge PR B3)
- `ruff check .` và `ruff format --check .` xanh.
- `pytest` simulator và platform xanh; số test = tổng hai bên (trừ test trùng đã gỡ).
- `python -c "import smplatform.<module>"` cho mọi module (bắt lỗi thiếu `__init__`/import chéo).
- `docker build` các image: `platform/Dockerfile`, `infra/images/spark`, `infra/images/spark-jobs`, image `spark-job` của batch.
- `docker compose up` đủ dịch vụ; chạy `scripts/local-streaming.sh` (luồng nhanh) và `--help` các CLI batch
  (`batch_ingest_cli`, `bronze_loader_cli`, `gold.reconcile`).
- Chưa chạy dữ liệu thật ở bước này (theo thoả thuận: một lần test đầy đủ sau khi xong cả luồng, trước K8s).

### B5. Dọn sau merge (mỗi mục một PR riêng vào `dev`)
1. Đổi bố cục code batch sang bố cục `dev_manh`: `ingest/` → `ingestion/batch/`, `batch/*` → `processing/batch/*`,
   `serve/` → `serving/postgres/` (hoặc bỏ nếu Q2 = Cassandra), `spark.py`/`postgres.py` → `infra/`. Dùng `git mv` để giữ lịch sử.
2. Gộp logic trùng: `rules/quality.py` ↔ `core/quality.py`; `batch/registry` ↔ `core/labels.py` +
   `processing/common/labels.py`; `batch/gold/job.py` ↔ `processing/common/gold.py`.
3. Lớp phục vụ theo Q2: `batch/gold/publish.py` ghi vào Cassandra (có `signal_state`); luồng nhanh ghi `provisional`,
   batch ghi `final`/`retracted`, quy tắc "provisional chỉ ghi đè provisional".
4. Airflow: thêm task batch vào `smart_money_daily` (batch ingest → bronze loader → silver → prices → registry →
   gold → baseline → reconcile), chạy trước `wallets` → `analytics`.
5. Docs: gộp `Doc/` và `docs/design/` về một chỗ; cập nhật `tasks/plan.md`, `todo.md`, `changelog.md`.

### B6. Sau khi xong
- Các nhánh làm tiếp (`feature/architect`, `dev_manh`, …) tạo lại từ `dev` mới; không làm tiếp trên nhánh cũ.
- Chạy test dữ liệu thật đầy đủ một lần trên `dev` trước khi lên K8s.

## 4. Rủi ro

| Rủi ro | Giảm thiểu |
|---|---|
| Port simulator sai, mất tính tất định của replay | Giữ nguyên test `test_determinism.py`, fixtures v3; so output trước/sau trên cùng seed |
| Hai luồng ghi đè bảng Delta của nhau | Q5 + kiểm tra `rg "bronze/transfers|silver/transfers|gold/alerts"` sau B3 |
| Lệch phiên bản Delta làm hỏng bảng cũ | Dữ liệu dev local có thể xoá đi tạo lại; không dùng bảng cũ sau khi đổi `delta-spark` |
| PR B3 quá lớn, khó review | Commit merge chỉ resolve conflict; mọi đổi tên/gộp logic để B5 |
| Nhánh phụ lệch thêm trong lúc gộp | B0 tạm dừng push; nhánh phụ merge `dev` vào ngay sau B3 |
