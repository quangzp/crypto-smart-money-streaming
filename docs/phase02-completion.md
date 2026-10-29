# PHASE 02 — Bàn giao code và kiểm chứng

Ngày: 2026-10-23. Phạm vi: vận hành crawler multi-chain, native transfer.
Trạng thái: code và kiểm thử mock đã hoàn thiện; kiểm chứng API thật còn bị chặn vì thiếu key.

## Kết quả

| Bộ test | Trước sửa | Sau sửa |
|---|---:|---:|
| Toàn simulator | 71 pass / 7 fail | 118 pass / 6 fail |
| Nhóm crawler, storage, vận hành PHASE 02 | — | 85 pass / 0 fail |
| Test vận hành mới | — | 46 pass / 0 fail |

Không đánh dấu xfail, bỏ test hay sửa các test clock/server để làm xanh giả.
Đã sửa một lỗi cũ: INSERT OR IGNORE nuốt cả lỗi CHECK constraint. Nay chỉ bỏ qua trùng khóa.
Các test multi-chain cũ đều pass; test HTTP error sanitization chuyển fixture từ 401 sang 500,
vì 401/403 nay được phân loại là lỗi quyền truy cập không retry và có test riêng.

## Những gì đã làm

- Thêm --limit-addresses và --max-requests, kiểm tra tham số, đếm cả request retry/tra block.
- Hỗ trợ cả --out và --output khi xuất ví; từ chối chain-id không khớp slug.
- Khai báo python-dotenv; nạp .env ở gốc repo, giữ ưu tiên argument > env > file.
- Từ chối key mẫu, YAML sai cấu trúc, địa chỉ sai hoặc metadata ví khác chain.
- Kiểm tra chain của DB trước khi chạy migration; đóng connection khi bị từ chối.
- Chặn việc tính giao dịch native revert như một lần chuyển tiền thành công.
- Phân biệt HTTP 401/403, lỗi quyền API, rate limit, dữ liệu rỗng và envelope hỏng.
- Che key cả dạng URL-encoded trong lỗi được xử lý và log INFO của httpx.
- Kiểm thử ngắt giữa trang và ngắt sau ghi dữ liệu nhưng trước ghi watermark.
  Nhiều giao dịch cùng block; mở lại DB và kiểm tra đủ từng hash, không trùng trên cả bốn chain.
- Kiểm thử CLI dừng theo budget, chạy tiếp và thu đủ dữ liệu mà không reset DB.
- Thêm script inspect_backfill.py đọc DB ở chế độ read-only, xuất JSON và link đối chiếu.
- Cập nhật hướng dẫn PowerShell, số lượng ví và giới hạn API theo tài liệu chính thức.
- Build wheel simulator thành công; không thêm dependency runtime cho Spark/cloud/dashboard.

## Danh sách ví được giữ nguyên

| Chain | Chain ID | Số ví | Nhóm |
|---|---:|---:|---|
| Ethereum | 1 | 223 | 78 FUND_MM, 141 CEX, 4 OTHER |
| Base | 8453 | 100 | 4 FUND_MM, 7 CEX, 89 OTHER |
| BSC | 56 | 150 | 19 FUND_MM, 115 CEX, 16 OTHER |
| Avalanche | 43114 | 150 | 150 CEX |

Đã đối chiếu địa chỉ ba chain mới với đúng chainId trong CSV đính kèm.
CSV có 144378 bản ghi; git blob SHA sau chuẩn hóa CRLF→LF khớp metadata nguồn:
a792297da2fcfb70478e286f3f75150185f9a24c.
Không tự tạo ví hoặc gán 89 OTHER trên Base thành ví cá voi/hoạt động gần đây.
Thử xuất một ví từ CSV local thành công cho từng chain mà không gọi GitHub.

## Kiểm chứng thật chưa thực hiện

Môi trường không có ETHERSCAN_API_KEY và bản source không chứa .env.
Không gọi Etherscan với key giả; không sử dụng mock như bằng chứng dữ liệu blockchain thật.
Do đó chưa có chain nào được xác nhận crawl thật trong lượt này, chưa xác nhận số giao dịch,
khoảng block hoặc quyền truy cập của key của người dùng.

Sau khi điền key, dùng RUN_PHASE02.md để chạy một ví mỗi chain với budget 20 request,
xuất báo cáo SQLite và đối chiếu vài hash/block/from/to/amount trên explorer.
Khi thử chống trùng/resume bằng API thật, dùng cùng khoảng block cố định;
--days 1 được tính lại mỗi lần nên không phải phép so sánh cùng cửa sổ dữ liệu.
Nếu key bị từ chối chain, ghi đúng trạng thái blocked; không gọi đó là crawl thành công.
Tài liệu chính thức: https://docs.etherscan.io/common-error-messages,
https://docs.etherscan.io/rate-limits, https://docs.etherscan.io/supported-chains.

## Sáu lỗi baseline ngoài phạm vi crawler

- test_clock.py::test_loop_wraps_to_window_start
- test_server.py::test_pagination_cursor
- test_server.py::test_control_speed_and_status
- test_server.py::test_control_seek_clamped
- test_server.py::test_control_loop_toggle
- test_server.py::test_head_moves_at_configured_speed

Chúng đã lỗi trên source gốc trong cùng môi trường. Không thay đổi server/clock hay contract
Data API trong PHASE 02 này. Không coi toàn bộ test simulator là đã pass.

## Cách sử dụng bản ZIP

Giải nén ra thư mục mới, đọc RUN_PHASE02.md và cài lại simulator để nhận python-dotenv.
Bản ZIP chứa source và CSV nguồn; không kèm .env, database, .git, cache hay dependencies.
Nếu chép file thay đổi vào repo đang làm, giữ lại .env/DB và thay đổi chưa commit của bạn;
không cần thay cả repository hoặc reset Git. Không tự commit, push hay merge.

Bằng chứng có cấu trúc: phase02-verification.json. Danh sách file thay đổi ở cuối tài liệu.

## File thay đổi

- `.env.example`
- `.gitignore`
- `README.md`
- `RUN_PHASE02.md`
- `docs/multi-chain-crawler.md`
- `docs/phase02-completion.md`
- `docs/phase02-verification.json`
- `simulator/pyproject.toml`
- `simulator/scripts/build_seed_addresses.py`
- `simulator/scripts/inspect_backfill.py`
- `simulator/src/simulator/backfill/cli.py`
- `simulator/src/simulator/backfill/etherscan.py`
- `simulator/src/simulator/storage/sqlite.py`
- `simulator/tests/test_multi_chain.py`
- `simulator/tests/test_phase02_operations.py`
