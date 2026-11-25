# Drill dữ liệu (GĐ6 — chịu lỗi liên quan đến dữ liệu)

Drill hạ tầng ([README.md](README.md)) hỏi "dịch vụ có sống lại không". Drill dữ liệu hỏi câu khác:
**sau sự cố, dữ liệu có còn đúng không** — không mất (I1), không trùng (I2), tất định (I3), không hạ
cấp (I4), hội tụ Lambda (I5), khôi phục được (I6). Mỗi drill tiêm đúng một lỗi rồi chấm PASS/FAIL
bằng `smbatch.verify`, không bằng mắt. Kết quả nối vào [results.md](results.md) (môi trường
`local-offline` hoặc `local-docker`).

## Công cụ

**Proxy lỗi** `simulator.faultproxy` — đứng giữa client và Data API, không sửa simulator (AD1):

```bash
python -m simulator.faultproxy --upstream http://localhost:8000 --port 8100
# trỏ client qua proxy: poller DATA_API_URL=http://localhost:8100, batch API_BASE_URL=http://localhost:8100
curl -X PUT localhost:8100/_proxy/faults -H 'content-type: application/json' \
     -d '{"duplicate_rate":0.2,"replay_rate":0.3,"paths":["/v3/transfers"],"seed":4}'
curl localhost:8100/_proxy/stats          # đã tiêm bao nhiêu: duplicated, replayed_pages, error_500…
curl -X POST localhost:8100/_proxy/reset  # tắt mọi lỗi
```

| Lỗi | Tham số | Dùng cho |
|---|---|---|
| Lỗi HTTP | `error_rate`, `error_status` (500/422/429) | DD4, GĐ4 (4xx không mở mạch) |
| Chậm | `latency_ms`, `latency_rate` | timeout / retry |
| Trùng bản ghi | `duplicate_rate` | DD4 |
| Gửi lại trang | `replay_rate` (`next_cursor` trỏ về chính trang đó, mỗi trang một lần) | DD4 |
| Lệch thứ tự | `reorder` | DD5 |
| Field lạ | `drift_rate` (thêm `_proxy_drift`) | DD6 |
| Giấu block | `drop_blocks: [[lo, hi]]` (giả lập reorg) | DD9 |

`paths` giới hạn theo tiền tố (`/v1/` = Real-time, `/v3/` = Batching); `seed` ⇒ chạy lại ra đúng lỗi cũ.

**Bộ drill offline** `smbatch.drills` — không cần Docker. Simulator thật (đọc `simulator.db`) và proxy
chạy trong tiến trình; `BatchIngestWorker` + `DataApiClient` thật (retry, breaker) kéo một cửa sổ
6000 block cuối (~3,6k transfer, có alert FUND_MM → CEX) → raw → bronze → `smbatch.silver.job` / `smbatch.gold.job` thật (Spark,
tiến trình con nên giết được) → verify. Postgres được thay bằng `InMemoryRangeStore` và tắt khoá ghi.

```bash
python -m smbatch.drills run                 # baseline + DD3 DD4 DD5 DD6 DD7 DD10 DD11 (~25 phút)
python -m smbatch.drills run DD10 --reuse    # dùng lại baseline đã chạy
```

Mỗi drill có lake riêng dưới `data/drills/<làn>/` (log từng job ở đó) và so dấu vân tay silver + ba
bảng gold với làn `baseline` chạy sạch. Báo cáo JSON đầy đủ: `data/drills/report-*.json`.

## Danh sách drill

| # | Lỗi tiêm | Bất biến | Chạy ở |
|---|---|---|---|
| DD1 | `kill -9` poller giữa burst 100× | I1 (Data API ⊆ Kafka) | **Docker** (`smplatform.drills`) |
| DD2 | `kill -9` driver stream giữa ingest và giữa `foreachBatch` | I2, I3 | **Docker** (`smplatform.drills`) |
| DD3 | Kill job silver (sau 2 micro-batch) và gold (đã ghi alerts, chưa ghi manifest) rồi chạy lại; kill ingest / bronze_loader / publish | I1, I2, I3, I4 | **offline**; phần Postgres: **Docker** (`smbatch.drills_docker`) |
| DD4 | Trùng 20% bản ghi + gửi lại 30% trang + 15% request lỗi 500 + một dải nạp bronze hai lần | I1, I2, I3 | **offline** |
| DD5 | Đảo thứ tự trong trang + nạp các dải bronze lệch thứ tự | I3 | **offline**; trễ quá watermark: test GĐ4 + Docker |
| DD6 | Field lạ ở 20% bản ghi | quarantine `unexpected_field`, cổng `BLOCKED`, gold thoát 3, I1 | **offline** |
| DD7 | Bảng giá thiếu một ngày ETH ⇒ sửa giá ⇒ dựng lại silver | I1 (`missing_price`), I3 | **offline** |
| DD8 | Stream chết lâu hơn retention Kafka | `stream_offsets_skipped_total`; I5 | **Docker** (`smplatform.drills`); I5: `smbatch.drills_docker` |
| DD9 | Block Real-time đã thấy biến mất ở bản chốt (`drop_blocks` trên `/v3`) | I4: `retracted` | **Docker** (`smbatch.drills_docker`) |
| DD10 | Ghi đè nhầm gold, rồi xoá thư mục một bảng gold | I6, I3 | **offline** |
| DD11 | Cùng cửa sổ, cắt dải 250/1000/2000 block, trang 200/1000/5000, micro-batch 2/4/tất cả | I3 identical | **offline** |
| DD12 | Đối chiếu Lambda sau một chu kỳ đầy đủ trên dữ liệu thật | I1–I5, D2 parity | **Docker** (`smplatform.drills seed --full` + `smbatch.drills_docker`) |

## Drill Real-time trên Docker (`smplatform.drills`)

DD1, DD2, DD8 tự động, chạy trong WSL/Linux (cần `setsid`/`kill -9`), từ gốc repo:

```bash
export PYTHONPATH=platform/src:simulator/src DRIVER_MEMORY=1g
python -m smplatform.drills run DD1 DD2 DD8 --cores 2 --db ~/.cache/smart-money/drills/simulator.db
# WSL chưa bật tích hợp Docker Desktop: DOCKER="/mnt/c/Program Files/Docker/Docker/resources/bin/docker.exe"
```

Dựng Kafka + Cassandra + Redis (profile `streaming`), simulator thật trên 6000 block cuối, poller
thật → Kafka, rồi stream `smplatform.processing.streaming.pipeline` thật với `AVAILABLE_NOW=1`
(xử lý hết Kafka rồi dừng, `MAX_OFFSETS_PER_TRIGGER=500` ⇒ nhiều micro-batch). Không chạy relay/notifier
nên không gửi Discord/Telegram. Mỗi làn một lake + checkpoint dưới `~/.cache/smart-money/drills/<làn>/`;
Cassandra được `TRUNCATE` trước mỗi làn. Dấu vân tay: silver + 3 bảng gold Delta và 5 bảng Cassandra
(`alerts`, `metric_points`, `metric_entities`, `entity_dump_totals`, `wallet_transfers`; bỏ cột `updated_at`).
Tải: ~4 GB RAM (Kafka ≤ 1 GB, Cassandra ≤ 1,5 GB, Spark driver 1 GB) — đừng chạy cùng test Spark.

- **DD1:** reset topic + cursor; simulator 100 block/s; `kill -9` poller ở 40% cửa sổ, 5 s sau chạy lại;
  chờ head tới cuối và poller hai vòng liền không còn bản ghi mới. Ground truth hỏi thẳng Data API
  từng ví seed (không qua poller): mọi khoá phải có trên `transfers.v1` ∪ DLQ (I1), không có khoá lạ.
- **DD2:** làn sạch rồi làn bị `kill -9` driver hai lần — khi bronze có commit thứ hai (giữa ingest
  Kafka → bronze) và khi silver vừa commit (giữa `foreachBatch`, trước gold/Cassandra) — chạy lại tới
  khi xong: silver, gold alerts duy nhất (I2); lake + Cassandra identical với làn sạch (I3).
- **DD8:** stream đọc nửa cửa sổ rồi dừng; đặt `retention.ms=1000,segment.ms=1000` (qua
  `kafka-configs.sh`), poller nạp nốt; chờ broker xoá segment; chạy lại stream ⇒ thoát 0, log dải offset
  bị bỏ. Config được trả lại sau drill.

### Kết quả Docker (2026-11-22)

| # | Kết quả | Bằng chứng | RTO |
|---|---|---|---|
| DD1 | PASS | `kill -9` ở head 26178684; 3581 bản ghi Data API ⇒ Kafka 3557 khoá valid + 24 DLQ, thiếu 0, lạ 0; 19 bản trùng do poller gửi lại sau khi chết (cursor chỉ tiến sau `flush`) | 38 s (bắt kịp head) |
| DD2 | PASS | silver 3557 dòng duy nhất, 2 alert; lake (silver 3557, metrics 1h 438, 1d 78, alerts 2) + Cassandra (`metric_points` 1968, `wallet_transfers` 7114, …) identical với làn sạch. Lần chạy lại sau kill thứ hai: `0 giao dịch mới, 2 ngày được tính lại` — không ghi trùng silver nhưng tính lại gold dở dang | 40 s |
| DD8 | PASS | `478 offset Kafka bị bỏ (quá retention) trong dải {'transfers.v1': [...]}` ở cả `bronze` và `netflow_10m`; stream không treo, thoát 0 | 18 s |

DD2 cũng kiểm trên stack thật bản sửa cộng `decimal(38,18)` của Real-time (`netflow_10m` có state):
hai làn chia micro-batch khác nhau vẫn cho `metric_points` identical.

## Drill chu kỳ batch trên Docker (`smbatch.drills_docker`)

DD3 phần Postgres, DD8 phần I5 và DD9: mọi bước là CLI thật của luồng Batching (tiến trình con,
`kill -9` = `taskkill /F /T`), với Postgres (DB riêng `smart_money_drills`, tạo lại mỗi lượt; khoá
ghi `LAKE_WRITER_LOCK=1`) và Cassandra của compose. Lake local dưới `data/drills/<làn>/`. Chạy trên
Windows bằng venv gốc (`pyarrow`/`deltalake` cho `finalize`/`verify`):

```bash
# 1) sau `smplatform.drills run DD8` (Real-time có khoảng trống trong Cassandra):
python -m smbatch.drills_docker run DD8-I5          # finalize từ gold sạch (làn baseline offline)
# 2) nạp lại Real-time sạch (trong WSL) để có alert provisional cho DD9:
python -m smplatform.drills seed --cores 2 --db ~/.cache/smart-money/drills/simulator.db
# 3) Postgres cổng 5433 (POSTGRES_PORT=5433 docker compose --profile platform up -d postgres):
python -m smbatch.drills_docker run DD3-PG DD9      # một chu kỳ batch thật (~5 phút)
```

Chu kỳ DD3-PG + DD9: simulator (head = cuối DB) → proxy (`drop_blocks` một block có alert Real-time,
trễ 300 ms/request) → `batch_ingest_cli` → `bronze_loader_cli` → `silver.job` → `gold.job` →
`gold.publish` → `gold.finalize` → `verify check`.

- **Ingest:** `kill -9` khi ≥ 3 dải `done` và một dải đang `leased`; chờ lease (5 s) hết hạn; chạy lại
  ⇒ dải dở được nhận lại (`attempts = 2`).
- **Bronze loader:** một kết nối khác giữ `LOCK TABLE bronze_loads IN EXCLUSIVE MODE` ⇒ loader ghi
  xong bronze của dải đầu rồi treo ở `INSERT bronze_loads`; `kill -9` đúng lúc đó (Postgres báo
  backend chờ khoá); chạy lại ⇒ dải đó được nạp bronze lần hai.
- **Publish:** giữ `LOCK TABLE netflow_by_token IN SHARE MODE` ⇒ publish đã upsert `alerts`, `netflow`
  rồi treo ở bảng cuối; `kill -9` ⇒ Postgres phải không đổi (rollback); chạy lại ⇒ đủ.
- **DD9:** sau `finalize`, alert Real-time của block bị giấu phải là `retracted` / `source_missing`.
- **DD8-I5:** `finalize` + `verify check` (I4, I5) trên Cassandra còn khoảng trống của DD8.

### Kết quả chu kỳ batch (2026-11-22)

| # | Kết quả | Bằng chứng | RTO |
|---|---|---|---|
| DD8-I5 | PASS | Real-time bỏ lỡ cả 3 alert của cửa sổ (dải bị Kafka xoá); `alerts_final` có 3 bản `final` không có `provisional_severity` (Real-time chưa từng thấy); I4 `served_matches_gold`, I5 `converged` PASS | 3 s (`finalize`) |
| DD3-PG | PASS | ingest bị giết khi 3 dải done + 1 leased ⇒ dải đó làm lại sau lease; bronze_loader bị giết sau khi ghi bronze, `bronze_loads` = 0 ⇒ chạy lại nạp lần hai (bronze 4058 dòng, ingest 3584 — mọi dòng có mặt ở silver 3562 + quarantine 22); publish bị giết ⇒ Postgres `alerts`/`gold_publish` = 0/0, chạy lại ⇒ 2/1. `verify check`: I1 (`range_coverage` 12 dải liền, `ingest_vs_bronze`, `bronze_accounted`), I2 (silver + 3 bảng gold), I4, I5 PASS | 206 s (chạy lại ingest → publish) |
| DD9 | PASS | giấu block 26181892 (alert CRITICAL Real-time đã thấy) trên `/v3` ⇒ tx không có trong silver; `alerts_final`: alert đó `retracted` / `source_missing`, hai alert còn lại `final`; I4 (không hạ cấp, khớp gold) PASS | — |

## Drill hạ tầng liên quan dữ liệu — chưa chạy

01 (kill Kafka leader), 07 (MinIO mất quorum ghi), 09 (kill driver Spark trên K8s), 10 (khôi phục
lakehouse) kèm `verify`: **chưa chạy** ở lượt 2026-11-22 vì cụm kind HA không vừa RAM máy dev (xem
[README.md](README.md), mục "Ghi chú khi viết báo cáo"). Phần logic tương ứng đã được kiểm ở mức ứng
dụng: DD1 (mất bản ghi khi producer chết), DD2 (kill driver stream), DD10 (ghi đè / xoá gold).

## DD12 — chu kỳ đầy đủ trên dữ liệu thật

Lần chạy dữ liệu thật duy nhất: cả `simulator.db` (block 25706193–26182249, 2026-08-07 → 2026-10-13,
806.534 transfer), không tiêm lỗi.

```bash
# Real-time (WSL): simulator đặt head ở cuối, poller kéo cả lịch sử một lượt, stream AVAILABLE_NOW
DRIVER_MEMORY=3g python -m smplatform.drills seed --full --max-offsets 50000 --cores 3 \
    --db ~/.cache/smart-money/drills/simulator.db
# copy lake Real-time (silver/transfers + gold/alerts) sang data/drills/rt-full-lake (cho parity)
# Batching (Windows): ingest → bronze → silver → gold → publish → finalize → verify check + parity
python -m smbatch.drills_docker run DD12
```

| Bước | Kết quả |
|---|---|
| Real-time | poller nạp 808.584 bản ghi + 1.610 DLQ trong 58 s; stream 235 s ⇒ silver 804.916, **2 alert** |
| Batching | 96 dải ingest; bronze 806.534 = silver 805.150 + quarantine 1.384 (1.184 `amount_must_be_positive`, 200 `token_address_mismatch`); **1.272 alert**; cả chu kỳ 615 s (silver 347 s, gold 188 s) |
| `verify check` | I1 (`range_coverage` 96 dải liền, `ingest_vs_bronze`, `bronze_accounted`), I2 (silver + 3 bảng gold), I4 (`served_matches_gold`, 1.272 alert, không hạ cấp), I5 (`converged`) — tất cả PASS |
| `verify parity` (D2) | PASS: 2 alert khớp; **1.270 alert chỉ có ở Batching, đều thuộc nguyên nhân `deposit_label`**; 0 `unexplained` |

**Giải thích khoảng cách 2 ↔ 1.272:** gần như mọi alert của Batching có đích là ví deposit *suy ra*
(ví chuyển tiếp vào sàn), không nằm trong nhãn chung (seed + nhãn tay). Batching suy ra ví deposit
as-of trong gold (≥ N lần chuyển tiếp trong T giờ); Real-time dùng heuristic khác (tỉ lệ chuyển vào
một sàn) và nhãn đó do job `wallets` tạo, trễ một chu kỳ — lượt chạy này không có nhãn deposit cho
Real-time. Đây là khác biệt thiết kế Lambda đã ghi trong `smbatch.verify.parity`, không phải mất dữ
liệu: `finalize` chốt cả 1.272 alert vào `alerts_final` nên dashboard hiện đủ (I5).

> **Lưu ý cho team — nhãn ví deposit ở Real-time**
>
> - **Ví deposit là gì:** mỗi khách của sàn có địa chỉ nạp riêng; tiền vào đó rồi được gom về hot
>   wallet. Danh bạ nhãn (`config/seed_addresses.yaml` + nhãn tay) chỉ có hot wallet, nên giao dịch
>   "quỹ → ví deposit" chỉ thành alert khi ví deposit đã được *suy ra* là của sàn.
> - **Hiện trạng:** Batching tự suy trong job gold (`smbatch/registry/heuristic.py`: ≥ 3 lần chuyển
>   tiếp vào hot wallet của một sàn trong 24 giờ, `config/gold.yaml`). Real-time **không tự suy**: stream
>   chỉ đọc bảng `<LAKE_ROOT>/gold/deposit_addresses` do job riêng
>   `smplatform/processing/batch/wallets.py` ghi (heuristic khác: `labels.infer_deposits`, tỉ lệ chuyển
>   vào một sàn). Job `wallets` đọc silver **của Real-time** và ghi bảng đó; stream đọc lại nhãn mỗi
>   micro-batch. Bảng chưa có ⇒ Real-time chỉ còn nhãn hot wallet ⇒ ít alert hẳn. Không mất dữ liệu:
>   Batching vẫn chốt đủ vào `alerts_final`.
> - **Trên cluster: đã có lịch** — DAG Airflow `smart_money_daily` (`platform/dags/smart_money_daily.py`),
>   task `gold_wallets`, 01:30 hằng ngày. Cần bảo đảm DAG này được bật. Nhãn deposit của Real-time vì
>   thế trễ tới ~1 ngày, và **chưa có gì** trước lần chạy đầu tiên sau khi triển khai.
> - **Ở local (demo, drill): không có Airflow** — `scripts/local-streaming.sh` và
>   `smplatform.drills` không gọi `wallets` (chỉ `scripts/local-pipeline.sh` có). DD12 vì thế chạy
>   Real-time không có nhãn deposit (2 so với 1.272 alert). Muốn Real-time báo các alert này ở local:
>   sau khi stream đã có silver, chạy `python -m smplatform.processing.batch.wallets` (cùng
>   `LAKE_ROOT`), các micro-batch sau sẽ dùng nhãn mới.
> - **Hướng sửa (chưa làm, việc tính năng):** cho Real-time dùng chung nhãn deposit do Batching suy ra
>   (Batching là chuẩn) thay vì heuristic riêng ⇒ `verify parity` chỉ còn lệch do độ trễ.
> - **Giới hạn vốn có:** ví deposit **mới** chỉ được nhận ra sau vài lần chuyển tiếp, nên lần nạp đầu
>   vào ví mới Real-time không thể biết ngay; Batching chốt lại sau (`finalize`).

## Kết quả offline (2026-11-22)

Cửa sổ 26176250–26182249: 3585 transfer → silver 3563, quarantine 22 (21 `amount_must_be_positive`,
1 `token_address_mismatch` — lỗi có sẵn trong dữ liệu thật), 3 alert, ~5,6k dòng netflow. Chi tiết
từng kiểm: [results.md](results.md) (dòng `local-offline`) và `data/drills/report-*.json`.

| # | Kết quả | Bằng chứng | RTO |
|---|---|---|---|
| DD3 | PASS | silver bị giết sau 2 micro-batch, gold bị giết sau khi ghi `alerts` mà chưa ghi manifest; chạy lại ⇒ silver + 3 bảng gold identical | 259 s (chạy lại silver + gold) |
| DD4 | PASS | proxy: 934 bản trùng, 13 trang gửi lại, 10 lỗi 500 (retry); bronze 6337 dòng (sạch 3585) ⇒ silver/gold identical, I1/I2 PASS | — |
| DD5 | PASS | 12/12 trang bị đảo + dải nạp lệch thứ tự ⇒ identical | — |
| DD6 | PASS | 730 bản drift ⇒ đúng 730 `unexpected_field`; cổng `BLOCKED`; gold thoát 3, không ghi gì; I1 PASS | — |
| DD7 | PASS | thiếu giá ETH 2026-10-12 ⇒ 785 `missing_price` (không mất: I1 PASS); sửa giá + dựng lại ⇒ identical | 223 s |
| DD10 | PASS | ghi đè `alerts` ⇒ `restore-gold` 0,03 s ⇒ identical; xoá thư mục `netflow` ⇒ `recover` thoát 2 ⇒ job gold dựng lại ⇒ identical | 166 s |
| DD11 | PASS | dải 250/1000/2000, trang 200/1000/5000 (32/6/3 trang), 12/2/1 commit silver ⇒ cả ba identical | — |

**Lỗi drill tìm ra (đã sửa):** lượt đầu DD3 **FAIL** — sau khi silver bị giết và chạy lại, 940/5566 dòng
`netflow` lệch ở chữ số cuối (`37749.52047411226` ↔ `…225`). Gold cộng `value_usd` kiểu double: thứ tự
cộng theo cách chia file của silver, silver chạy lại chia khác ⇒ tổng khác ⇒ vi phạm I3. Sửa: mọi tổng
tiền của gold (netflow, baseline z-score) cộng bằng `decimal(38,18)` rồi mới về double
(`rules.transform.exact_sum_usd`); test `test_netflow_sums_do_not_depend_on_row_order` FAIL trên code
cũ, PASS trên code mới. Sửa ở gold chứ không nới dấu vân tay (làm tròn khi so) — dashboard và
`finalize` đọc đúng các con số này.
