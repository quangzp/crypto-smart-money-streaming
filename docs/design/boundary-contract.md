# Boundary Contract — Hợp đồng biên giới giữa Bài 1 (Data Simulator) và Bài 2 (Platform)

> Tài liệu ràng buộc cả 4 thành viên. Chốt trong tuần 1. **Mọi thay đổi phải tăng version của mục tương ứng và cập nhật cả hai phía trong cùng một PR.**

## 1. Nguyên tắc

- Bài 1 (Data Simulator) có đúng một trách nhiệm: khiến Bài 2 tin rằng nó đang tiêu thụ **dữ liệu blockchain live**.
- Bài 2 chỉ được tiếp xúc với dữ liệu qua **Kafka topic `transfers.v1`**. Bài 2 **cấm biết** nguồn phía sau (Etherscan thật, replay từ bronze, hay synthetic) — đây là điều kiện để demo "live" và để hai bài chạy song song.
- Mọi khối lượng nghiệp vụ (alert, netflow, giá) thuộc Bài 2. Bài 1 không chứa logic kinh doanh.

## 2. Transfer Schema — v1

Đơn vị dữ liệu di chuyển qua biên giới. Ghi dạng JSON trên Kafka (wire format); Avro/Schema Registry là nâng cấp tương lai, không bắt buộc MVP.

```jsonc
{
  "schema_version": "v1",
  "tx_hash": "0xabc...",            // 66 ký tự hex, lowercase
  "log_index": 3,                    // vị trí event trong tx; 0 nếu native ETH transfer
  "block_number": 21000000,
  "block_time": 1727300110,          // unix seconds UTC — EVENT TIME duy nhất của hệ thống
  "from_address": "0xdbf49...",      // lowercase, không checksum
  "to_address": "0x28c6c...",       // lowercase; null = contract creation (bị quarantine)
  "token_symbol": "USDT",            // một trong: ETH | USDT | USDC | WBTC (v1 whitelist)
  "token_address": "0xdac17...",    // lowercase; null với native ETH
  "amount": "15000000.0",           // số lượng token, đơn vị human-readable, decimal string
  "amount_raw": "15000000000000000000000000", // smallest unit, decimal string
  "price_usd": 1.0,                  // giá token tại block_time
  "value_usd": 15000000.0,           // = amount * price_usd
  "source": "etherscan"             // etherscan | rpc | synthetic | replay
}
```

Quy tắc schema:
- `block_time` là **event time** duy nhất được dùng cho mọi windowing/ordering. Cấm dùng ingest-time làm event time.
- Tiền tệ tính toán là `value_usd`. Sai `price_usd` = sai toàn bộ NetFlow.
- Thêm field mới = giữ field cũ, tăng `schema_version` (v2) khi có breaking change.
- Thông tin nhãn thực thể (FUND_MM/CEX/OTHER) **không nằm trong Transfer** — đó là việc của Label Registry phía Bài 2.

## 3. Kafka

| Điều khoản | Giá trị |
|---|---|
| Topic dữ liệu | `transfers.v1` |
| Topic dead-letter | `transfers.v1.dlq` (message lỗi schema/quality + lý do) |
| Partition key | `from_address` — đảm bảo thứ tự event-time per-address trong partition |
| Ordering | Event-time tăng dần trong mỗi partition (bảo đảm bởi producer) |
| Delivery (producer → Kafka) | At-least-once; consumer phía Bài 2 phải idempotent (dedup thêm 1 lớp) |
| Dedup key | `tx_hash + log_index` — duy nhất toàn cục |
| Serialization | JSON, UTF-8 |

## 4. IngestSource — interface duy nhất của mọi nguồn

```python
from typing import Iterator, Protocol

class IngestSource(Protocol):
    """Mọi nguồn dữ liệu — live, replay, synthetic — hiện thực interface này."""
    def name(self) -> str: ...
    def stream(self) -> Iterator[Transfer]:  # Transfer = schema v1, đã qua parse
        ...
```

| Implementation | Thuộc bài | Ghi chú |
|---|---|---|
| `EtherscanSource` | 1 | REST poll/backfill theo địa chỉ seed |
| `RpcSource` | 1 | Provider RPC (log Transfer events) |
| `SyntheticSource` | 1 | Kịch bản giả lập có đáp án biết trước (deterministic, seed được) |
| `ReplaySource` | 1 | Đọc bronze store theo event-time, tốc độ 1x/10x/100x, hỗ trợ from/to timestamp và loop |

Cả 4 đầu ra nối vào **Quality Gate → Kafka Producer** — cùng một đường ống. Bài 2 chỉ thấy Kafka.

## 5. Replay Service — tham số vận hành

| Tham số | Giá trị |
|---|---|
| `--speed` | `1x` (realtime) · `10x` · `100x` |
| `--from` / `--to` | khoảng event-time phát lại |
| `--loop` | phát lặp vô hạn (cho load test/HPA demo) |
| `--source` | bronze (mặc định) |

Replay giữ nguyên thứ tự event-time và không phát trùng `tx_hash+log_index` trong một phiên.

## 6. Quality Gate (nằm phía Bài 1, trước Kafka)

1. Bắt buộc non-null: `tx_hash, block_number, block_time, from_address, token_symbol, amount, value_usd`.
2. Địa chỉ lowercase hex hợp lệ; `token_symbol` trong whitelist v1.
3. `value_usd >= 0`; `amount > 0`.
4. Dedup theo `tx_hash + log_index` (state của producer).
5. Vi phạm → `transfers.v1.dlq` kèm lý do; không bao giờ drop lặng lẽ.

## 7. Phạm vi dữ liệu v1

- Chain: Ethereum mainnet. Token: ETH, USDT, USDC, WBTC.
- Seed list: ~100–300 địa chỉ từ `eth-labels` (quỹ/MM: Wintermute, Jump, Cumberland, DWF… + ví nạp/hot CEX: Binance, Coinbase, OKX, Bybit…) — file `config/seed_addresses.yaml`, có `entity_name` + `entity_type` sơ bộ (`FUND_MM | CEX | OTHER`) để Bài 2 xây Label Registry.
- Độ phủ lịch sử mục tiêu: ≥ 8 tuần (mở rộng khi free tier cho phép).

## 8. Quy trình thay đổi hợp đồng

1. Mở PR sửa file này, ghi rõ mục + version thay đổi.
2. Cập nhật fixtures test (`tests/fixtures/transfer_v1/`) và synthetic generator cùng PR.
3. Cả 4 owner (A–D) approve trước khi merge. Không có hot-fix âm thầm.
