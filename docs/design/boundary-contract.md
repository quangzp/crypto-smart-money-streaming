# Boundary Contract — Hợp đồng biên giới giữa Bài 1 (Data Simulator) và Bài 2 (Platform)

> **v3.1 — chốt 2026-10-14.** Thêm **endpoint đẩy `WS /v3/stream`** (§2.7) cho luồng thu thập
> real-time — mô phỏng websocket của node ở production (`eth_subscribe newHeads/logs`). Bài 2 thu thập
> bằng **2 luồng độc lập**: real-time = `/v3/stream` (đẩy, chưa chốt) · lịch sử = `/v3/transfers`
> (kéo, đã chốt — trễ N block do Bài 2 cấu hình). `/v1/*` gỡ dời sang v3.2.
>
> **v3.0 — duyệt 2026-10-14 (cả 4 owner A–D).** Ba thay đổi so với v2.0:
> (1) endpoint mới **`GET /v3/transfers` theo khoảng block** (mọi địa chỉ, 1 lần gọi/khoảng) thay cho kéo theo từng ví;
> (2) **cursor khóa tổng** `(block_number, log_index, tx_hash)` — v2 sort theo `(block_number, log_index)` không duy nhất và cursor theo block kẹt khi 1 block > `limit`;
> (3) **loop có dịch thời gian** (replay epoch) để load test sinh event mới.
> Lý do: refactor luồng Real-time AD9 (`tasks/plan.md`), `architecture.md` §10.
> Lịch sử: v1 = Kafka topic `transfers.v1` · v2.0 = Data API v1 theo địa chỉ · v3.0 = theo khoảng block · v3.1 = bản này.
> Tài liệu ràng buộc cả 4 thành viên. Mọi thay đổi phải tăng version và cập nhật cả hai phía trong cùng một PR.

## 1. Nguyên tắc

- Bài 1 (Data Simulator) có đúng một trách nhiệm: phục vụ **Data API** — HTTP API phát dữ liệu blockchain mô phỏng (do backfill thu thập từ Etherscan thật hoặc seed synthetic), khiến Bài 2 xử lý nó như một **nguồn dữ liệu ngoài thật**.
- Bài 2 **không biết và không cần biết** phía sau API là mock server hay nguồn thật — đường code ingestion của Bài 2 giống hệt production. Mapping production của từng endpoint: §2.5.
- Bài 1 **không chứa logic kinh doanh** (alert, netflow, giá, nhãn → Bài 2). Bài 1 không trả `value_usd`, không trả nhãn ví.
- Tất cả những thứ sau là **nội bộ Bài 2**: Kafka `transfers.v1`/`alerts.v1`, Transfer schema, raw zone, bronze/silver/gold, label registry, con trỏ ingest.
- Bài 1 chạy hoàn toàn trên host (host/CI, không Docker image, không K8s); việc Bài 2 với tới API là cấu hình mạng hạ tầng — local: `http://localhost:8000` / `ws://localhost:8000` (`docs/design/local-run.md`), K8s (Phase 4): `host.docker.internal` (`docs/design/ingestion.md` D1).
- **Hai kênh, cùng một dữ liệu:** `/v3/stream` (đẩy) và `/v3/transfers` (kéo) phục vụ **cùng tập bản ghi** cho cùng block — nội dung từng block identical (§3.3). Khác nhau chỉ ở cách giao và thời điểm Bài 2 nhận.

## 2. Data plane (mặc định port 8000)

### 2.1. `GET /v3/head`

```jsonc
{ "schema_version": "v3", "chain_id": 1, "head_block": 21000500 }
```

`head_block` = block mô phỏng hiện tại theo đồng hồ ảo (§5). **Đơn điệu không giảm** kể cả khi loop (§5.2) — trừ khi control plane `seek` lùi.

### 2.2. `GET /v3/transfers` — theo khoảng block (endpoint chính)

Trả **mọi transfer** trong dataset có `block_number ∈ [from_block, to_block]`, không lọc theo địa chỉ. Bài 2 tự lọc/enrich bằng label registry của mình.

| Tham số | Bắt buộc | Ý nghĩa |
|---|---|---|
| `from_block` | ✓ | Block tối thiểu (inclusive) |
| `to_block` | | Block tối đa (inclusive). Bỏ qua → `head_block`. **Bị chặn bởi đồng hồ**: lớn hơn head → rút về head |
| `cursor` | | Opaque string lấy từ `next_cursor` của trang trước — tiếp tục **ngay sau** bản ghi cuối (exclusive) trong cùng khoảng `[from_block, to_block]` |
| `limit` | | Mặc định 1000, tối đa 5000 |

```jsonc
{
  "schema_version": "v3",
  "chain_id": 1,
  "from_block": 100,
  "to_block": 105,            // đã clamp theo head
  "transfers": [
    {
      "tx_hash": "0x…",        // 66 hex lowercase
      "log_index": 0,          // 0 với native ETH (không duy nhất trong block — xem §3.2)
      "block_number": 100,
      "block_time": 1727300100,// unix seconds UTC — event time duy nhất
      "from_address": "0x…",
      "to_address": "0x…",     // null = contract creation (Bài 2 tự quarantine)
      "token_symbol": "USDT",  // whitelist: ETH | USDT | USDC | WBTC
      "token_address": "0x…",  // null với native ETH
      "amount_raw": "15000000",
      "decimals": 6
    }
  ],
  "next_cursor": "…",          // opaque; null khi đã trả hết khoảng
  "complete_through_block": null // = to_block khi next_cursor null; null khi còn trang
}
```

**Pagination:**

- Gọi lặp với **cùng** `from_block`/`to_block` + `cursor = next_cursor` đến khi `next_cursor = null`.
- Cursor là khóa tổng §3.2, exclusive ⇒ **không trả trùng, không kẹt** khi một block có nhiều bản ghi hơn `limit` (dataset thật có block tới 1,461 bản ghi).
- `complete_through_block` non-null ⇒ mọi bản ghi `≤ complete_through_block` đã trả đủ. Con trỏ ingest phía Bài 2 = `complete_through_block + 1`.
- Cursor chỉ hợp lệ với đúng cặp `from_block`/`to_block` đã sinh ra nó; sai cặp → `422`.

### 2.3. `GET /v3/tokens`

Trả whitelist token của hợp đồng: `{"schema_version": "v3", "whitelist": ["ETH","USDT","USDC","WBTC"]}`.

### 2.4. Golden fixtures

`simulator/tests/fixtures/data_api_v3/` — nguồn chân lý của shape; cả hai phía test theo đây. Bắt buộc có: 1 khoảng nhiều trang, 1 block có > `limit` bản ghi, 1 cặp bản ghi trùng `(block_number, log_index)` khác `tx_hash`, 1 contract creation (`to_address = null`), 1 khoảng qua ranh giới replay epoch (§5.2). Kênh đẩy (§2.7): 1 chuỗi message `transfers` + `head` của cùng khoảng block, kèm test **parity**: gộp message đẩy == kết quả `/v3/transfers` cùng khoảng.

### 2.5. Mapping production (để Bài 2 "không biết" là mock)

| Endpoint v3 | Production tương đương |
|---|---|
| `/v3/head` | `eth_blockNumber` / subscribe `newHeads` |
| `/v3/transfers?from_block&to_block` | `eth_getLogs` (topic `Transfer`, 3 contract USDT/USDC/WBTC) + native ETH value transfer của block (trace/`eth_getBlockByNumber`) |
| `WS /v3/stream` | `eth_subscribe("newHeads")` + `eth_subscribe("logs", {topics: [Transfer]})` qua websocket của node (Reth/Erigon/QuickNode…) |

### 2.6. Deprecated — `GET /v1/head`, `GET /v1/transfers?address=…`

Giữ nguyên ngữ nghĩa v2.0 (per-address, cursor = block) **cho tới khi T3.0b verified**, sau đó gỡ ở v3.2. Không phát triển thêm; client mới chỉ dùng `/v3/*`. Lưu ý đã biết của v1: cursor theo block kẹt khi 1 block > `limit` (poller cũ bỏ qua phần còn lại của block).

### 2.7. `WS /v3/stream` — kênh đẩy real-time (mới ở v3.1)

WebSocket; server **chủ động đẩy** transfer của các block mới ngay khi đồng hồ ảo (§5) tiến tới block đó. Không chờ chốt — block mới nhất có thể bị thay đổi ở production (reorg); mock không mô phỏng reorg.

| Tham số query | Bắt buộc | Ý nghĩa |
|---|---|---|
| `from_block` | | Bắt đầu đẩy từ block này (inclusive). Bỏ qua → `head_block + 1` (chỉ nhận block mới). Dùng để **resume** sau khi mất kết nối |

Message server → client (JSON text frame):

```jsonc
// 1) transfer của một khoảng block vừa tiến tới (mỗi nhịp đồng hồ ≤ 1 message, có thể chia nhiều part)
{
  "type": "transfers",
  "schema_version": "v3",
  "chain_id": 1,
  "from_block": 101,
  "to_block": 103,
  "part": 0, "last_part": true,      // khoảng > 5000 bản ghi được chia part, cùng from/to_block
  "transfers": [ /* cùng shape bản ghi với /v3/transfers §2.2, sort theo khóa tổng §3.1 */ ],
  "complete_through_block": 103      // chỉ có ở part cuối: mọi bản ghi ≤ block này đã gửi đủ
}

// 2) nhịp sống — gửi khi không có transfer mới (≥ 1 lần / 5 giây wall-time)
{ "type": "head", "schema_version": "v3", "chain_id": 1, "head_block": 103 }
```

**Bảo chứng kênh đẩy:**

- Trong một kết nối: các khoảng block liên tiếp, không chồng, không bỏ sót; mỗi block giao **đúng một lần**.
- Qua các lần kết nối: **at-least-once** — client resume bằng `from_block = complete_through_block + 1` của message cuối đã xử lý; có thể nhận lại phần biên, dedup bằng `tx_hash + log_index` (§3.2) phía Bài 2.
- Nội dung bản ghi của một block **identical** với `/v3/transfers` cho block đó (§3.3), kể cả khi loop (replay epoch §5.2).
- Client chậm: server giữ tối đa 1.000 message trong hàng đợi gửi; vượt ngưỡng → đóng kết nối mã `4429`, client resume theo cơ chế trên.

Mã đóng kết nối: `1000` bình thường · `4400` tham số sai (`from_block` vượt head…) · `4429` client quá chậm · `4503` reserved cho failure injection (mô phỏng mất websocket — RCA T4.3).

Production: websocket của node **có thể rớt message** khi mất kết nối; Bài 2 không dựa vào kênh đẩy để đủ dữ liệu — luồng lịch sử (`/v3/transfers`, đã chốt) là nguồn đầy đủ cho luồng Batching.

## 3. Bảo chứng hợp đồng

1. Kết quả sort theo **khóa tổng `(block_number, log_index, tx_hash)`** tăng dần.
2. `tx_hash + log_index` duy nhất toàn cục (dedup key — Bài 2 dedup thêm 1 lớp). **`(block_number, log_index)` KHÔNG duy nhất** (native ETH đều `log_index = 0`; dataset thật có 74,182 nhóm trùng) — vì vậy khóa sort/cursor phải gồm `tx_hash`.
3. Response bất biến với cùng tham số (determinism — không phụ thuộc tốc độ đồng hồ, kể cả khi loop: replay epoch suy ra từ block ảo, §5.2).
4. `block_time` là event time duy nhất; cấm dùng ingest-time làm event time.
5. **`block_time` đơn điệu không giảm theo `block_number`** và cùng thang thời gian với dữ liệu thật (~12s/block) — áp dụng cả cho dữ liệu synthetic. *(Mới ở v3: v2 synthetic dùng `block_number × 12` → năm 1979.)*
6. `amount > 0`; `to_address = null` chỉ với contract creation.

## 4. Phân việc hai bên

| Thành phần | Thuộc bài |
|---|---|
| Backfill CLI (Etherscan thật → SQLite, pace ≤5 req/s, retry, resume) | 1 |
| Mock server Data API v3 (REST + **WS `/v3/stream`**) + virtual clock (1x/10x/100x, loop có replay epoch, seek) | 1 |
| Synthetic scenario seeding (ground-truth), `block_time` theo §3.5 | 1 seed vào DB → Bài 2 test qua HTTP/WS |
| **Listener real-time**: `/v3/stream` → Kafka `transfers.v1` (chỉ chuyển tiếp, không gate, không lưu raw) | 2 |
| **Batch ingest**: `/v3/transfers` tới `head − N` (N cấu hình, mặc định 2) → raw zone + bronze (thẳng vào lakehouse, không qua Kafka) | 2 |
| Join giá → `value_usd`; label registry (gồm deposit address) | 2 |
| Kafka topics, Transfer schema, Spark stream/batch, serving | 2 (nội bộ) |

## 5. Control plane (mặc định port 8001) — Bài 2 KHÔNG phụ thuộc

`POST /control/speed {"speed": float}` · `POST /control/seek {"block": int}` · `POST /control/loop {"enabled": bool}` · `GET /control/status`.

### 5.1. Tốc độ

**speed = số block/giây wall-time** (1x = 1 block/giây ≈ 12x thời gian thực của Ethereum; 100x = 100 block/giây ≈ 20 phút event-time mỗi giây). Loop tắt: head chặn tại `max_block`.

### 5.2. Loop có dịch thời gian (replay epoch)

Đồng hồ chạy trên **block ảo** `v` đơn điệu tăng. Gọi `L = max_block − min_block + 1` (số block của dataset), `T = block_time(max_block) − block_time(min_block) + 12`:

- `epoch = (v − min_block) div L`, block vật lý `p = min_block + (v − min_block) mod L`.
- Bản ghi phục vụ ở epoch `e`: `block_number = p + e·L`, `block_time = block_time_gốc + e·T`, `tx_hash = tx_hash_gốc` nếu `e = 0`, ngược lại `"0x" + sha256(tx_hash_gốc + ":" + e)`. Các field khác giữ nguyên.
- Hệ quả: mỗi vòng sinh **event mới** (dedup_key mới, event-time tiếp tục tăng) → load test dài hạn chạy đủ pipeline nghiệp vụ; §3.3 determinism vẫn giữ (cùng `v` → cùng bản ghi).
- `/control/status` trả thêm `replay_epoch` (chỉ control plane — data plane không lộ epoch).
- `seek` nhận block ảo; lùi block là thao tác chủ động của người vận hành (Bài 2 coi như nguồn rewind, dedup lo phần trùng).

Dùng cho load test, demo và điều khiển từ Streamlit (T4.2).

## 6. Lỗi

- `422` — tham số sai (`from_block` vượt head, `from_block > to_block`, cursor không khớp khoảng, `limit` ngoài biên…).
- `429` — reserved cho pace enforcement (không bật mặc định).
- `503` — reserved cho failure injection (RCA T4.3).
- WebSocket `/v3/stream`: mã đóng kết nối ở §2.7.

## 7. Phạm vi dữ liệu

- Chain: Ethereum mainnet. Token whitelist: ETH, USDT, USDC, WBTC.
- **Vũ trụ dữ liệu của mock** = mọi transfer trong DB simulator, tức các transfer chạm ≥ 1 địa chỉ đã backfill. Production (`eth_getLogs`) trả toàn bộ transfer của chain — Bài 2 phải chịu được cả hai (lọc bằng label registry, không giả định mọi bản ghi đều có nhãn).
- `config/seed_addresses.yaml` là artifact dùng chung: Bài 1 backfill theo nó. Bài 2 **không** dùng nó làm label registry (AD10 — registry dựng riêng phía Bài 2).
- DB của Bài 1 (SQLite) lưu canonical + raw payload; chỉ là nguồn cấp của Data API — không phải kho của project (kho = Delta Lakehouse phía Bài 2).
- Độ phủ lịch sử mục tiêu: ≥ 8 tuần.

## 8. Quy trình thay đổi hợp đồng

1. Mở PR sửa file này, ghi rõ mục + tăng version.
2. Cập nhật golden fixtures (`simulator/tests/fixtures/data_api_v3/`) và test cả hai phía trong cùng PR.
3. Cả 4 owner (A–D) approve trước khi merge. Không có hot-fix âm thầm.

## 9. Changelog

| Version | Ngày | Thay đổi |
|---|---|---|
| v1 | 2026-09 | Biên giới = Kafka topic `transfers.v1` + pydantic `Transfer` |
| v2.0 | 2026-09 | Biên giới = Data API v1 tự định nghĩa, poll theo địa chỉ |
| v3.0 | 2026-10-14 | `/v3/transfers` theo khoảng block; cursor khóa tổng `(block_number, log_index, tx_hash)`; `complete_through_block`; loop có replay epoch; bảo chứng `block_time` đơn điệu (§3.5); `/v1/*` deprecated tới khi T3.0b verified |
| **v3.1** | **2026-10-14** | `WS /v3/stream` kênh đẩy real-time (§2.7) — Bài 2 thu thập 2 luồng (đẩy chưa chốt / kéo đã chốt); parity 2 kênh; gỡ `/v1/*` dời sang v3.2 |
