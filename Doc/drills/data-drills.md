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
| DD1 | `kill -9` poller giữa burst 100× | I1 (`final`), I2 | Docker |
| DD2 | `kill -9` driver stream giữa `foreachBatch` | I2, I3 | Docker |
| DD3 | Kill job silver (sau 2 micro-batch) và gold (đã ghi alerts, chưa ghi manifest) rồi chạy lại | I1, I2, I3 | **offline**; kill ingest / bronze_loader / publish: Docker |
| DD4 | Trùng 20% bản ghi + gửi lại 30% trang + 15% request lỗi 500 + một dải nạp bronze hai lần | I1, I2, I3 | **offline** |
| DD5 | Đảo thứ tự trong trang + nạp các dải bronze lệch thứ tự | I3 | **offline**; trễ quá watermark: test GĐ4 + Docker |
| DD6 | Field lạ ở 20% bản ghi | quarantine `unexpected_field`, cổng `BLOCKED`, gold thoát 3, I1 | **offline** |
| DD7 | Bảng giá thiếu một ngày ETH ⇒ sửa giá ⇒ dựng lại silver | I1 (`missing_price`), I3 | **offline** |
| DD8 | Stream chết lâu hơn retention Kafka | `stream_offsets_skipped_total`; I5 | Docker |
| DD9 | Block Real-time đã thấy biến mất ở bản chốt (`drop_blocks` trên `/v3`) | I4: `retracted` | Docker |
| DD10 | Ghi đè nhầm gold, rồi xoá thư mục một bảng gold | I6, I3 | **offline** |
| DD11 | Cùng cửa sổ, cắt dải 250/1000/2000 block, trang 200/1000/5000, micro-batch 2/4/tất cả | I3 identical | **offline** |
| DD12 | Đối chiếu Lambda sau một chu kỳ đầy đủ | I5, D2 parity | Docker |

## Drill cần stack Docker

Chạy `scripts/local-streaming.sh` (Kafka, Cassandra, Postgres, MinIO, poller, stream) và
`scripts/local-batch.sh`, với poller và batch ingest trỏ qua proxy. Mỗi drill kết thúc bằng
`python -m smbatch.verify check` (+ `parity` cho DD12).

- **DD1:** `POST /control/speed {"speed":100}`; `kill -9` tiến trình poller giữa chừng; chạy lại; sau
  một chu kỳ batch: `verify check` I1 (dải, ingest↔bronze), I2; số alert `final` không thiếu.
- **DD2:** `kill -9` driver `smart-money-stream` khi log báo đang ở `foreachBatch`; chạy lại từ
  checkpoint; dấu vân tay gold Real-time trước/sau bằng nhau, alert duy nhất (I2, I3).
- **DD3 (phần Postgres):** giết `smbatch.ingest.batch_ingest_cli` giữa dải (lease hết hạn ⇒ làm lại),
  `bronze_loader_cli` sau khi ghi bronze trước khi ghi `bronze_loads`, `gold.publish` giữa
  transaction (rollback); chạy lại `smbatch.pipeline run`; I1/I2/I4 PASS.
- **DD8:** đặt `retention.ms=60000` cho `transfers.v1`, dừng stream > 2 phút trong khi poller vẫn
  ghi; chạy lại stream ⇒ `stream_offsets_skipped_total` > 0 và log dải offset bị bỏ; sau chu kỳ
  batch + `finalize`: `verify check` I5 PASS (dashboard hiện bản `final`).
- **DD9:** để Real-time thấy một dải block, rồi bật `drop_blocks` cho dải đó trên `/v3/transfers`
  trước khi batch ingest tới; sau gold + `finalize`: alert Real-time của dải đó ở `alerts_final`
  là `retracted` lý do `source_missing`; I4 PASS.
- **DD12:** một chu kỳ đầy đủ trên dữ liệu thật (lần chạy dữ liệu thật duy nhất, xem
  `tasks/fault-tolerance-plan.md`): `verify check` I5 + `verify parity` — phân loại khoảng cách số
  alert hai luồng theo nguyên nhân đã biết.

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
