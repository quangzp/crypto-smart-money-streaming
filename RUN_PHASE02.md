# Chạy crawler PHASE 02 trên Windows PowerShell

Mở PowerShell ở gốc repo, nơi có `config`, `simulator`, `platform`.
Phần này lấy lịch sử giao dịch từ Etherscan V2 vào SQLite; không cần Docker hay cloud.

## 1. Cài Python 3.12 và dependencies

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e "./simulator[dev]"
```

Dùng Python trong `.venv` trực tiếp nên không cần thay đổi ExecutionPolicy.

## 2. Cấu hình key trên máy

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
```

Điền key Etherscan vào `ETHERSCAN_API_KEY`. Không gửi key vào chat, không commit `.env`.
Thứ tự ưu tiên: `--api-key` > biến môi trường đã có > `.env` tại gốc repo.
Nếu trước đó đã đặt `$env:ETHERSCAN_API_KEY`, biến này tiếp tục được ưu tiên.

Key Etherscan V2 và quyền truy cập chain là hai điều cần kiểm tra riêng.
Một lỗi từ chối free tier chứng minh đường gọi/xử lý lỗi, chưa chứng minh crawl giao dịch thành công.

## 3. Crawl mẫu một ví

Các file danh sách ví đã có sẵn. Chạy lần lượt, mỗi lệnh tối đa 20 HTTP request:

```powershell
.\.venv\Scripts\python.exe -m simulator.backfill.cli --chain bsc --limit-addresses 1 --days 1 --pace 1 --max-requests 20 --db sample_bsc.db
.\.venv\Scripts\python.exe -m simulator.backfill.cli --chain base --limit-addresses 1 --days 1 --pace 1 --max-requests 20 --db sample_base.db
.\.venv\Scripts\python.exe -m simulator.backfill.cli --chain avalanche --limit-addresses 1 --days 1 --pace 1 --max-requests 20 --db sample_avalanche.db
.\.venv\Scripts\python.exe -m simulator.backfill.cli --chain ethereum --limit-addresses 1 --days 1 --pace 1 --max-requests 20 --db sample_ethereum.db --token-contracts
```

`--pace 1` là một request/giây. Budget bao gồm retry và hai lần tra timestamp thành block.
`--limit-addresses 1` chỉ chọn một địa chỉ có nhãn; chưa xác nhận ví đó hoạt động gần đây.
Kết quả 0 giao dịch cần được ghi nhận đúng là không có dữ liệu trong mẫu đã chọn.

Mã thoát: `0` hoàn thành yêu cầu; `1` lỗi API/DB; `2` tham số không hợp lệ hoặc dừng theo budget
(phân biệt bằng thông báo); `130` người dùng dừng bằng Ctrl+C.
Dừng theo budget chưa phải crawl xong; chạy lại để tiếp tục, không xóa DB.

## 4. Kiểm tra và lưu bằng chứng

```powershell
.\.venv\Scripts\python.exe simulator/scripts/inspect_backfill.py --db sample_bsc.db --out artifacts/bsc-before.json
```

JSON chứa chain metadata, số bản ghi, khoảng block đã lưu, tiến độ và vài giao dịch mẫu,
có link explorer để đối chiếu hash/block/from/to/amount. Script chỉ đọc DB;
`explorer_verified: false` nhắc rằng việc đối chiếu explorer vẫn cần thực hiện.

Chạy lại lệnh crawl với **cùng khoảng block cố định** để thử resume/chống trùng.
Hai số block thật xuất hiện trong dòng `Khoảng block thực tế` của lần đầu.
Không dùng hai lần `--days 1` làm bằng chứng chống trùng vì cửa sổ thời gian sẽ dịch chuyển.
Sau đó xuất `artifacts/bsc-after.json` và so sánh tập hash cùng số bản ghi.

Lưu ý: cơ chế resume bỏ qua block đã hoàn tất, nên việc chạy lại và thấy số lượng không đổi
chưa đủ chứng minh khóa chống trùng; bộ test có kiểm tra riêng việc ghi lặp cùng một trang dữ liệu.

## 5. Xuất danh sách mẫu khác, không cần tìm ví thủ công

Repo kèm CSV nguồn để có thể xuất offline:

```powershell
.\.venv\Scripts\python.exe simulator/scripts/build_seed_addresses.py --chain bsc --csv config/accounts.csv --limit 2 --out config/seed_sample_bsc.yaml
```

Cả `--out` và `--output` đều hợp lệ. Giữ `--chain` và `--chain-id` nhất quán.

## 6. Kiểm thử

```powershell
.\.venv\Scripts\python.exe -m pytest -c simulator/pyproject.toml simulator/tests/test_phase02_operations.py simulator/tests/test_multi_chain.py simulator/tests/test_backfill_progress.py simulator/tests/test_etherscan_client.py simulator/tests/test_backfill_transform.py simulator/tests/test_db_schema.py
```

Kết quả kiểm tra/baseline và giới hạn còn lại nằm trong `docs/phase02-completion.md`.
Đây là crawler native transfer: Base ETH, BSC BNB, Avalanche AVAX; Ethereum giữ token whitelist cũ.
Không bao gồm internal transactions, mọi ERC-20 hay phân tích multi-chain xuyên suốt dashboard.
