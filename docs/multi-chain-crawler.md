# Hướng dẫn Vận hành Crawler Multi-Chain (Phase 01 & Phase 02)

Tài liệu hướng dẫn vận hành, cấu hình, quản lý danh bạ ví và mở rộng module crawler on-chain (Simulator Backfill CLI) đa chuỗi hỗ trợ **Ethereum**, **Base**, **BNB Smart Chain (BSC)** và **Avalanche C-Chain**.

---

## 1. Danh sách Blockchain Hỗ trợ

| Blockchain | Slug CLI | Chain ID | Native Token | Decimals | Whitelist Tokens Hỗ trợ | File Danh bạ Ví Mặc định | File DB Mặc định |
|---|---|---:|---|---:|---|---|---|
| **Ethereum** | `ethereum` | `1` | `ETH` | `18` | `USDT`, `USDC`, `WBTC` | `config/seed_addresses.yaml` | `simulator.db` |
| **Base** | `base` | `8453` | `ETH` | `18` | *Chỉ native transfer* | `config/seed_addresses_base.yaml` | `simulator_base.db` |
| **BNB Smart Chain** | `bsc` | `56` | `BNB` | `18` | *Chỉ native transfer* | `config/seed_addresses_bsc.yaml` | `simulator_bsc.db` |
| **Avalanche C-Chain** | `avalanche` | `43114` | `AVAX` | `18` | *Chỉ native transfer* | `config/seed_addresses_avalanche.yaml` | `simulator_avalanche.db` |

Cấu hình tập trung được định nghĩa tại [`config/chains.yaml`](../config/chains.yaml).

---

## 2. Nguồn Nhãn và Công cụ Xuất Danh bạ Ví Theo Chain

### 2.1. Nguồn dữ liệu nhãn công khai
Dự án sử dụng dataset nhãn cộng đồng nguồn mở [`dawsbot/eth-labels`](https://github.com/dawsbot/eth-labels) (phiên bản snapshot `v1`):
- URL file nguồn CSV: `https://raw.githubusercontent.com/dawsbot/eth-labels/v1/data/csv/accounts.csv`
- Tập dữ liệu này chứa hơn 130,000 nhãn phân tách theo cột `chainId` (Ethereum: 1, BSC: 56, Base: 8453, Avalanche: 43114, Arbitrum: 42161, Optimism: 10, Polygon: 137, Fantom: 250, Celo: 42220).

### 2.2. Script trích xuất và chuẩn hóa: `simulator/scripts/build_seed_addresses.py`
Script hỗ trợ các tùy chọn:
- Tự động tải từ GitHub raw URL nếu file nguồn local chưa tồn tại.
- Lọc chính xác theo `chain_id` tương ứng với slug chain (`--chain base|bsc|avalanche|ethereum`).
- Chuẩn hóa định dạng địa chỉ EVM (`^0x[0-9a-fA-F]{40}$`), loại bỏ hoàn toàn các địa chỉ bị cắt ngắn dạng `0x...` do scraper giao diện.
- Khử trùng lặp địa chỉ (deduplication) trên từng chain.
- Phân loại thực thể (`CEX`, `FUND_MM`, `OTHER`) dựa trên nhãn ví.
- Ưu tiên chọn các ví thuộc nhóm **Quỹ đầu tư / Market Maker** (`FUND_MM`) và **Sàn giao dịch** (`CEX`) theo mục tiêu phát hiện Smart Money của dự án.
- Tùy chọn `--limit` để giới hạn số ví xuất ra bộ mẫu nhỏ.

**Ví dụ lệnh xuất lại danh bạ ví trên PowerShell:**
```powershell
# Xuất 100 ví Base (Chain ID 8453)
python simulator/scripts/build_seed_addresses.py --chain base --limit 100 --output config/seed_addresses_base.yaml

# Xuất 150 ví BSC (Chain ID 56)
python simulator/scripts/build_seed_addresses.py --chain bsc --limit 150 --output config/seed_addresses_bsc.yaml

# Xuất 150 ví Avalanche (Chain ID 43114)
python simulator/scripts/build_seed_addresses.py --chain avalanche --limit 150 --output config/seed_addresses_avalanche.yaml
```

Các file danh bạ ví chính thức đã tạo và được nạp vào repository:
- [`config/seed_addresses_base.yaml`](../config/seed_addresses_base.yaml): 100 ví Base (4 FUND_MM, 7 CEX, 89 OTHER; chưa xác minh hoạt động gần đây).
- [`config/seed_addresses_bsc.yaml`](../config/seed_addresses_bsc.yaml): 150 ví BSC (Binance Hot/Cold, Binance Staking, Gate.io, DWF Labs, Jump Trading, Amber Group...).
- [`config/seed_addresses_avalanche.yaml`](../config/seed_addresses_avalanche.yaml): 150 ví Avalanche C-Chain (Binance, Bitfinex, Bitget, OKX...).
- [`config/seed_addresses.yaml`](../config/seed_addresses.yaml): 223 ví Ethereum (78 FUND_MM, 141 CEX, 4 OTHER; Chain 1).

---

## 3. Cấu hình API Key (Etherscan API V2)

Etherscan API V2 cung cấp endpoint thống nhất `https://api.etherscan.io/v2/api` và định tuyến theo tham số `chainid`.

### 3.1. Thứ tự ưu tiên nạp API Key
Hệ thống tự động nạp `.env` tại gốc repo, kể cả khi chạy từ thư mục khác, rồi áp dụng thứ tự ưu tiên sau:
1. **Tham số dòng lệnh `--api-key <KEY>`**: Ưu tiên cao nhất khi chạy kiểm thử hoặc ghi đè tạm thời.
2. **Biến môi trường hệ thống**: `$env:ETHERSCAN_API_KEY` (PowerShell) hoặc `export ETHERSCAN_API_KEY` (Linux/macOS).
3. **File cấu hình `.env`** ở thư mục gốc của repository.

### 3.2. Thiết lập qua file `.env`
Sao chép từ `.env.example`:
```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```
Mở file `.env` và điền key của bạn:
```env
ETHERSCAN_API_KEY=YOUR_ETHERSCAN_API_KEY_HERE
```
*(File `.env` đã được cấu hình trong `.gitignore`, không bao giờ commit lên repository).*

### 3.3. Thiết lập biến môi trường trên Windows PowerShell
```powershell
$env:ETHERSCAN_API_KEY="YOUR_ETHERSCAN_API_KEY_HERE"
```

### 3.4. Bảo vệ an toàn API Key
- URL request chứa tham số `apikey=...` được tự động che giấu thành `[REDACTED]` trong lỗi HTTP/API được client xử lý và log INFO của httpx. Không bật trace/debug của thư viện bên ngoài khi bàn giao log.

---

## 4. Kiểm tra Tiền điều kiện Trước khi Crawl (Pre-flight Checks)

Trước khi thực hiện gọi mạng, CLI tự động kiểm tra nghiêm ngặt:
1. **API Key**: Báo lỗi rõ ràng và dừng ngay nếu thiếu key.
2. **File danh sách ví**: Báo lỗi nếu đường dẫn không tồn tại hoặc file YAML rỗng.
3. **Định dạng địa chỉ**: Kiểm tra regex chuẩn EVM (`^0x[0-9a-fA-F]{40}$`), từ chối khởi chạy nếu có địa chỉ sai định dạng.
4. **Cách ly Cơ sở Dữ liệu & Bảo vệ Dữ liệu Cũ**:
   - Mỗi file SQLite có bảng `db_meta` lưu `chain_id` và `chain_name`.
   - Nếu mở nhầm file DB của chain khác (ví dụ dùng file `simulator.db` của Ethereum cho lệnh `--chain bsc`), hệ thống từ chối mở và dừng ngay lập tức.
   - **Bảo vệ DB cũ thiếu metadata**: Nếu một file DB SQLite cũ đã có bảng `transfers` hoặc `backfill_progress` nhưng chưa có metadata `chain_id`, hệ thống coi mặc định là dữ liệu Ethereum cũ và **nghiêm cấm** gán sang chain mới (`base`, `bsc`, `avalanche`), tránh ghi đè làm hỏng dữ liệu lịch sử.

---

## 5. Lệnh Chạy Mẫu Từng Chain (Thực tế & Dùng được Ngay)

> [!NOTE]
> Các lệnh dưới đây dùng file danh bạ ví và tham số thực tế sẵn có trong repo. Không dùng các biến giữ chỗ (placeholder).

### 5.1. Crawl kiểm tra mẫu 1 ví trong khoảng thời gian 1 ngày gần nhất
Thay vì chỉ định block cố định, dùng tham số `--days 1` để hệ thống tự động quy đổi timestamp thành block qua Etherscan API:

```powershell
# Crawl thử nghiệm 1 ví trên BSC với pace 2 request/giây
python -m simulator.backfill.cli --chain bsc --addresses config/seed_addresses_bsc.yaml --limit-addresses 1 --days 1 --pace 1 --max-requests 20

# Crawl thử nghiệm 1 ví trên Base
python -m simulator.backfill.cli --chain base --addresses config/seed_addresses_base.yaml --limit-addresses 1 --days 1 --pace 1 --max-requests 20

# Crawl thử nghiệm 1 ví trên Avalanche
python -m simulator.backfill.cli --chain avalanche --addresses config/seed_addresses_avalanche.yaml --limit-addresses 1 --days 1 --pace 1 --max-requests 20

# Crawl Ethereum (kiểm tra không bị hồi quy, hỗ trợ token contracts)
python -m simulator.backfill.cli --chain ethereum --addresses config/seed_addresses.yaml --limit-addresses 1 --days 1 --pace 1 --max-requests 20 --token-contracts
```

### 5.2. Crawl với khoảng block cụ thể
Để chạy một khoảng block cụ thể (ví dụ 100 block) trên BSC:
```powershell
# Bước 1: Có thể tra cứu block hiện tại trên bscscan.com hoặc chạy khoảng block xác định:
python -m simulator.backfill.cli --chain bsc --start-block 43000000 --end-block 43000100 --limit-addresses 1
```

### 5.3. Kiểm tra kết quả trong SQLite
Sau khi chạy, kiểm tra số lượng giao dịch đã lưu vào DB:
```powershell
# Kiểm tra tổng số bản ghi và thông tin chain trong DB simulator_bsc.db
python -c "import sqlite3; conn = sqlite3.connect('simulator_bsc.db'); conn.row_factory = sqlite3.Row; print('Chain metadata:', dict(conn.execute('SELECT key, value FROM db_meta').fetchall())); print('Số giao dịch native:', conn.execute('SELECT count(*) FROM transfers').fetchone()[0])"
```

### 5.4. Cơ chế Khử trùng lặp và Resume
- **Khử trùng lặp (Deduplication)**: Khóa chính `PRIMARY KEY (tx_hash, log_index)` đảm bảo khi chạy lại lệnh crawl, các giao dịch đã tồn tại sẽ được bỏ qua mà không làm tăng số bản ghi trùng lặp.
- **Resume tự động**: Tiến độ crawl theo từng địa chỉ được lưu tại bảng `backfill_progress (address, module, last_done_block, updated_at)`. Khi chạy lại, crawler tự động tiếp tục từ `last_done_block + 1`.

---

## 6. Xử lý Lỗi API Etherscan & Giới hạn Gói Cước

### 6.1. Nhận diện phản hồi từ chối Free Tier của Etherscan V2
Nếu key không có quyền truy cập chain, Etherscan API V2 có thể trả về thông điệp sau; cần kiểm tra từng chain thay vì suy luận từ một lần gọi:
```text
NOTOK — Free API access is not supported for this chain. Please upgrade your api plan for full chain coverage. https://etherscan.io/apis
```
Crawler đã được tích hợp lớp nhận diện chuyên biệt:
- Ném ra `EtherscanAccessError` thay vì `EtherscanError` thông thường.
- **Không retry lặp lại 6 lần**: Dừng ngay lập tức với mã thoát 1, tránh lãng phí thời gian và rate limit.
- Không coi phản hồi HTTP 200 kèm `status: 0` là thành công hoặc rỗng giao dịch.

### 6.2. Các lỗi thường gặp và cách xử lý
| Thông báo lỗi | Nguyên nhân | Cách khắc phục |
|---|---|---|
| `Cần --api-key hoặc biến môi trường ETHERSCAN_API_KEY...` | Chưa cung cấp API key qua bất kỳ kênh nào | Thiết lập key trong `.env` hoặc truyền `--api-key` |
| `Bảo vệ dữ liệu: Database '...' đã có dữ liệu nhưng không có metadata chain_id...` | Dùng DB cũ của Ethereum cho lệnh crawl chain mới | Trỏ tham số `--db` đến file DB mới của chain tương ứng |
| `Database '...' thuộc chain_id=1, không khớp với chain_id=56...` | Xung đột DB giữa các chain | Dùng file DB riêng theo từng chain |
| `Etherscan API lỗi quyền truy cập... Free API access is not supported for this chain` | API key Etherscan không có quyền truy cập chain phụ | Kiểm tra quyền theo tài liệu Etherscan; gói Lite là một lựa chọn. Key explorer khác không mặc định dùng được với V2 |

---

## 7. Giới hạn Phạm vi của Phase 02

1. **Native Token Transfers**:
   - Ethereum: `ETH` (giữ nguyên hành vi token ERC-20 hiện tại: USDT, USDC, WBTC).
   - Base: chỉ crawl `ETH` native transfer.
   - BSC: chỉ crawl `BNB` native transfer.
   - Avalanche C-Chain: chỉ crawl `AVAX` native transfer.
   - **Chưa bổ sung** token BEP-20 / ARC-20 như USDT, USDC trên 3 chain mới trong Phase 02.
2. **Biên giới hệ thống**:
   - Không can thiệp vào tầng phân tán Kafka, Spark Streaming, Cassandra, giao diện dashboard hay cloud.


## 8. Hoàn thiện vận hành và bằng chứng PHASE 02

- Hướng dẫn PowerShell có thể sao chép: [RUN_PHASE02.md](../RUN_PHASE02.md).
- CLI hỗ trợ `--limit-addresses` và `--max-requests`; budget tính cả retry/tra block.
- Khi dùng `--days`, CLI chốt cả block bắt đầu/kết thúc và in khoảng thật sau khi quy đổi.
- Kiểm tra địa chỉ trùng, YAML rỗng/sai cấu trúc và metadata chain trong file ví.
- DB bị từ chối vì sai chain được kiểm tra **trước migration**, tránh sửa DB rồi mới báo lỗi.
- Native transaction có `isError=1` hoặc `txreceipt_status=0` bị loại; không tính giao dịch revert như dòng tiền thành công.
- Chống trùng chỉ bỏ qua xung đột khóa `(tx_hash, log_index)`; lỗi schema không còn bị nuốt như giao dịch trùng.
- `simulator/scripts/inspect_backfill.py` xuất JSON bằng chứng, giữ chính xác amount uint256 và link explorer.
- Script đọc SQLite không tự xác nhận explorer; có link không đồng nghĩa đã đối chiếu giao dịch.
- Sáu lỗi clock/API replay từ baseline nằm ngoài thay đổi crawler này; chi tiết trong [báo cáo](phase02-completion.md).

Tài liệu API chính thức, đối chiếu ngày 2026-10-23:
- https://docs.etherscan.io/common-error-messages
- https://docs.etherscan.io/rate-limits
- https://docs.etherscan.io/supported-chains
- https://docs.etherscan.io/api-reference/endpoint/txlist

Free tier chỉ hỗ trợ một tập chain; quyền truy cập và hạn mức có thể thay đổi.
Không kết luận chỉ có Ethereum được dùng miễn phí, không mặc định phải mua PRO,
và không thay key Etherscan V2 bằng key BscScan/Snowtrace mà chưa kiểm tra adapter/endpoint.
