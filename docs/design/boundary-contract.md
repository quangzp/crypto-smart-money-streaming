# Boundary Contract — Hợp đồng biên giới giữa Bài 1 (Data Simulator) và Bài 2 (Platform)

> **v2.0** — Đổi mô hình biên giới: Kafka topic `transfers.v1` (v1) chuyển thành **Data API v1 — HTTP API tự định nghĩa do Bài 1 phục vụ**. Quyết định của project owner; lý do và review kiến trúc xem lịch sử PR.
> Tài liệu ràng buộc cả 4 thành viên. Mọi thay đổi phải tăng version và cập nhật cả hai phía trong cùng một PR.

## 1. Nguyên tắc

- Bài 1 (Data Simulator) có đúng một trách nhiệm: phục vụ **Data API v1** — một HTTP API phát dữ liệu blockchain mô phỏng (do backfill thu thập từ Etherscan thật hoặc seed synthetic), khiến Bài 2 xử lý nó như một **nguồn dữ liệu ngoài thật**.
- Bài 2 **không biết và không cần biết** phía sau API là mock server hay Etherscan thật — đường code ingestion của Bài 2 giống hệt production.
- Bài 1 **không chứa logic kinh doanh** (alert, netflow, giá → Bài 2). Bài 1 không trả `value_usd`.
- Tất cả những thứ sau là **nội bộ Bài 2**: Kafka `transfers.v1`, Transfer schema, raw zone, bronze/silver/gold, polling scheduler.
- Bài 1 chạy hoàn toàn ngoài K8s (host/CI, không Docker image); việc poller trong cluster với tới API là cấu hình mạng hạ tầng (xem `docs/design/infra-ram.md`).

## 2. Data plane (mặc định port 8000)

### 2.1. `GET /v1/head`

```jsonc
{ "schema_version": "v1", "chain_id": 1, "head_block": 21000500 }
```

`head_block` = block mô phỏng hiện tại theo đồng hồ ảo (§5).

### 2.2. `GET /v1/transfers`

| Tham số | Bắt buộc | Ý nghĩa |
|---|---|---|
| `address` | ✓ | Địa chỉ seed (hex 40, lowercase). Poller pull per-address |
| `from_block` | ✓ | Block tối thiểu (inclusive) |
| `to_block` | | Block tối đa (inclusive). Bỏ qua → dùng `head_block`. **Bị chặn bởi đồng hồ**: lớn hơn head → rút về head |
| `limit` | | Mặc định 500, tối đa 5000 |

```jsonc
{
  "schema_version": "v1",
  "chain_id": 1,
  "address": "0x…",
  "from_block": 100,
  "to_block": 105,
  "transfers": [
    {
      "tx_hash": "0x…",        // 66 hex lowercase
      "log_index": 0,          // 0 với native ETH
      "block_number": 100,
      "block_time": 1727300100,// unix seconds UTC — event time duy nhất
      "from_address": "0x…",
      "to_address": "0x…",     // null = contract creation (Bài 2 tự quarantine)
      "token_symbol": "USDT",  // whitelist v1: ETH | USDT | USDC | WBTC
      "token_address": "0x…",  // null với native ETH
      "amount_raw": "15000000",
      "decimals": 6
    }
  ],
  "next_cursor": 103           // block của bản ghi cuối khi còn data; null khi hết
}
```

Pagination: lần gọi tiếp theo dùng `from_block = next_cursor` — bản ghi trùng bị loại bởi dedup key (§4) phía Bài 2.

### 2.3. `GET /v1/tokens`

Trả whitelist token v1 của hợp đồng.

### 2.4. Golden fixtures

`simulator/tests/fixtures/data_api_v1/` — nguồn chân lý của shape; cả hai phía test gegen đây.

## 3. Bảo chứng hợp đồng

1. Kết quả sort theo `(block_number, log_index)` tăng dần.
2. `tx_hash + log_index` duy nhất toàn cục (dedup key — Bài 2 dedup thêm 1 lớp).
3. Response bất biến với cùng tham số (determinism — regardless of clock speed).
4. `block_time` là event time duy nhất; cấm dùng ingest-time làm event time.
5. `amount > 0`; `to_address = null` chỉ với contract creation.

## 4. Phân việc hai bên (sau v2.0)

| Thành phần | Thuộc bài |
|---|---|
| Backfill CLI (Etherscan thật → SQLite, pace ≤5 req/s, retry, resume) | 1 |
| Mock server Data API + virtual clock (1x/10x/100x, loop, seek) | 1 |
| Poller ingestion → quality gate → raw zone → bronze → Kafka producer | 2 |
| Join giá daily CoinGecko → `value_usd` | 2 |
| Kafka `transfers.v1` + `transfers.v1.dlq`, Transfer schema, spark, serving | 2 (nội bộ) |
| Synthetic scenario seeding (4 kịch bản ground-truth) | 1 seed vào DB → Bài 2 test qua HTTP |

## 5. Control plane (mặc định port 8001) — Bài 2 KHÔNG phụ thuộc

`POST /control/speed {"speed": float}` · `POST /control/seek {"block": int}` · `POST /control/loop {"enabled": bool}` · `GET /control/status`.

Ngữ nghĩa tốc độ: **speed = số block/giây wall-time** (1x = 1 block/giây, 100x = 100 block/giây). Head chặn tại `max_block` (hoặc loop quay về `min_block`). Dùng cho demo load test và điều khiển từ Streamlit (T4.2).

## 6. Lỗi

- `422` — tham số sai (address không hợp lệ, `from_block` vượt head…).
- `429` — reserved cho pace enforcement (không bật mặc định trong v1).
- `503` — reserved cho failure injection (RCA T4.3).

## 7. Phạm vi dữ liệu v1

- Chain: Ethereum mainnet. Token whitelist: ETH, USDT, USDC, WBTC.
- `config/seed_addresses.yaml` là artifact dùng chung: Bài 1 backfill theo nó, Bài 2 poller + Label Registry tiêu thụ — sửa nội dung phải cập nhật test cả hai phía trong cùng PR.
- DB của Bài 1 (SQLite) lưu canonical + raw payload; chỉ là nguồn cấp của Data API — không phải kho của project (kho = Delta Lakehouse phía Bài 2).
- Độ phủ lịch sử mục tiêu: ≥ 8 tuần.

## 8. Quy trình thay đổi hợp đồng

1. Mở PR sửa file này, ghi rõ mục + tăng version.
2. Cập nhật golden fixtures (`simulator/tests/fixtures/data_api_v1/`) và test cả hai phía trong cùng PR.
3. Cả 4 owner (A–D) approve trước khi merge. Không có hot-fix âm thầm.
