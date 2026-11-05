# Sổ tay Vận hành Discord Notifier (Runbook)

Tài liệu hướng dẫn cấu hình, vận hành, kiểm thử và xử lý sự cố cho hệ thống gửi cảnh báo Whale-to-Exchange qua Discord bot.

---

## 1. Tạo Discord Bot và lấy thông tin cấu hình

1. Truy cập [Discord Developer Portal](https://discord.com/developers/applications).
2. Nhấn **New Application**, đặt tên ứng dụng (ví dụ: `Crypto Smart Money Alerts`).
3. Điều hướng tới mục **Bot** ở menu bên trái:
   - Nhấn **Reset Token** để tạo Bot Token mới. Copy token này (chỉ hiển thị một lần).
   - **Lưu ý bảo mật:** Tuyệt đối không commit token vào Git hoặc chia sẻ công khai.
   - Phiên bản đầu tiên chỉ gửi tin nhắn qua REST API, **không cần bật** Privileged Gateway Intents (không cần Presence Intent hay Message Content Intent).
4. Phân quyền và mời bot vào Discord server:
   - Điều hướng tới **OAuth2** → **URL Generator**.
   - Chọn scope: `bot`.
   - Chọn Bot Permissions:
     - `View Channels`
     - `Send Messages`
     - `Embed Links`
     - `Read Message History` (khuyến nghị để hỗ trợ deduplication nonce)
     - *(Không cần quyền Administrator)*
   - Copy URL được tạo, mở trình duyệt và chọn Discord Server của bạn để cấp quyền mời bot.
5. Lấy Channel ID:
   - Trên ứng dụng Discord, vào **User Settings** → **Advanced** → bật **Developer Mode**.
   - Chuột phải vào text channel bạn muốn nhận thông báo → chọn **Copy Channel ID**.

---

## 2. Thiết lập Biến môi trường

Tạo hoặc cập nhật file `.env` (hoặc cấu hình Kubernetes Secret/ConfigMap):

```env
# Discord Settings
DISCORD_ENABLED=true
DISCORD_BOT_TOKEN="OTk5OTk5..."           # Token bí mật lấy ở Bước 1
DISCORD_CHANNEL_ID="123456789012345678"  # Text channel ID lấy ở Bước 1
DISCORD_GUILD_ID=""                      # (Tùy chọn) Server ID
DISCORD_MIN_USD=1000000                  # Ngưỡng tối thiểu gửi Discord ($1M)
DISCORD_SEVERITIES="HIGH,CRITICAL"       # Phân cấp mức độ

# Bộ lọc nâng cao (để trống nếu không lọc thêm)
DISCORD_TOKENS=""                        # Ví dụ: "ETH,WBTC"
DISCORD_ENTITIES=""                      # Ví dụ: "Binance,Wintermute"

# Chế độ thông báo & An toàn
NOTIFICATION_MODE=live                   # "live" | "demo" | "replay"
NOTIFICATION_DRY_RUN=true                # Mặc định true khi mới triển khai (chưa bắn HTTP thật)
NOTIFICATION_LEDGER_PATH="delivery_ledger.sqlite3"
DISCORD_MAX_MESSAGES_PER_MINUTE=10       # Giới hạn mềm chống flood
MAX_EVENT_AGE_SECONDS=900                # Quá 15 phút (900s) coi là stale và bỏ qua
DASHBOARD_PUBLIC_URL="http://localhost:8088"

# Kafka Topics
KAFKA_BOOTSTRAP="localhost:9092"
KAFKA_ALERT_TOPIC="alerts.v1"
KAFKA_ALERT_DLQ_TOPIC="alerts.discord.dlq.v1"
KAFKA_ALERT_CONSUMER_GROUP="discord-notifier-v1"
PROMETHEUS_PORT=9109
```

---

## 3. Các lệnh CLI hỗ trợ người vận hành

Chạy với module `smplatform.notifications`:

### 3.1. Kiểm tra cấu hình (`validate-config`)
Kiểm tra tính hợp lệ của tất cả các biến môi trường và đường dẫn kết nối. Token sẽ được che mờ tự động.

```bash
python -m smplatform.notifications validate-config
```

### 3.2. Xem trước giao diện Embed (`preview`)
Xem trước mẫu Discord message và format embed (màu sắc, field tiếng Việt, liên kết Etherscan/Dashboard):

```bash
# Xem trước cảnh báo HIGH
python -m smplatform.notifications preview --severity HIGH --usd 7500000

# Xem trước cảnh báo CRITICAL
python -m smplatform.notifications preview --severity CRITICAL --usd 15000000
```

### 3.3. Bắn tin nhắn kiểm thử trực tiếp (`send-test`)
Gửi một thông báo test demo lên channel đã cấu hình để xác nhận quyền và token hoạt động tốt:

```bash
python -m smplatform.notifications send-test --severity HIGH --usd 5000000
```

### 3.4. Chạy tiến trình Notifier (`run`)

```bash
python -m smplatform.notifications run
```

---

## 4. Chạy trong môi trường phát triển (Local & Docker)

### 4.1. Khởi động toàn bộ stack bằng script
`scripts/local-streaming.sh` đã tích hợp đầy đủ Alert Relay (Spark CDF) và Notifier:

Script này phát lại `real.db`, nên relay và notifier được đặt cùng chế độ `replay`.
Đây là streaming dữ liệu lịch sử, không phải nguồn blockchain live.
Pipeline và relay dùng chung `LAKE_ROOT=$WORK/lake` và `CHECKPOINT_ROOT=$WORK/checkpoints`.
Lần đầu mặc định `BOOTSTRAP_FROM_START=1` để đọc cả alert đang có trong Gold;
restart dùng checkpoint cũ. Có thể phát nhiều alert lịch sử: bắt đầu bằng dry-run.

Chạy trong Bash trên Linux/WSL với Docker, Java 17 và dependencies đã cài.
Script tự nạp `.env` ở gốc repo (dạng `KEY=value`, không dùng `$env:KEY=...`);
biến đã export trong shell được ưu tiên hơn `.env`.

```bash
# Kiểm tra đường dữ liệu, không gọi Discord thật
export NOTIFICATION_DRY_RUN=true
bash scripts/local-streaming.sh up
bash scripts/local-streaming.sh logs relay
bash scripts/local-streaming.sh logs notifier
```

Relay phải có log `đã publish ... alerts`; notifier phải có log `[DRY RUN]`.
Nếu chưa có alert, kiểm tra input có giao dịch FUND_MM → CEX/CEX_DEPOSIT khác entity,
giá trị từ $1M và danh bạ ví có đúng nhãn. Không phải giao dịch nào cũng sinh alert.

Khi đã kiểm chứng và muốn gửi alert từ dữ liệu giả lập lên channel thử nghiệm, điền vào `.env`
rồi chạy:

```bash
bash scripts/local-streaming.sh down
# .env: DISCORD_ENABLED=true, NOTIFICATION_DRY_RUN=false, DISCORD_BOT_TOKEN=..., DISCORD_CHANNEL_ID=...
unset NOTIFICATION_DRY_RUN   # bỏ giá trị true còn lại từ bước dry-run, nếu có
bash scripts/local-streaming.sh up
```

Script tách consumer group và ledger thành `dry-run` / `send`: lần chạy giả lập
không đánh dấu các alert thật là đã gửi. Group gửi mới đọc backlog Kafka còn retention,
có thể gửi cả alert lịch sử; giới hạn mặc định 10 tin/phút. Không dùng `reset` để đổi chế độ.
Giữ nguyên `$WORK` khi restart để giữ checkpoint và trạng thái chống trùng.
Ledger cũ `notifier_ledger.sqlite3` không tự migrate vào state mới: nếu đã gửi thật bằng
bản script cũ, cần đối soát/migrate ledger trước khi bật lại để tránh gửi lại lịch sử.

Để chạy live, cần nguồn ingestion live riêng, đồng thời đặt relay `SOURCE_MODE=live`
và notifier `NOTIFICATION_MODE=live`; không gắn nhãn live cho script replay này.
Chạy relay riêng với `BOOTSTRAP_FROM_START=0` để chỉ theo dõi commit mới sau bootstrap.

Kiểm tra từng chặng:

| Chặng | Bằng chứng cần thấy |
|---|---|
| Simulator → poller | `/v1/head` tăng, log poller có giao dịch |
| Poller → Spark | `transfers.v1` có record, Spark xử lý batch |
| Spark → Gold | Log batch có alert và bảng `$WORK/lake/gold/alerts` |
| Gold → Kafka | Log relay publish vào `alerts.v1` |
| Kafka → notifier | Ledger có pending/sent/skipped; xem lý do skipped |
| Notifier → Discord | Log message ID và message thực tế trong channel |

`send-test` bỏ qua Gold/Kafka nên không chứng minh pipeline thông suốt.
Test `test_notification_flow.py` kiểm tra mapping Gold row → consumer → ledger →
HTTP giả lập và chống trùng sau restart; không thay thế kiểm thử Spark/Kafka/Discord thật.

```bash
# Khởi động toàn bộ các dịch vụ
scripts/local-streaming.sh up

# Xem trạng thái (tiến trình, offset Kafka, bản ghi Ledger)
scripts/local-streaming.sh status

# Xem log Notifier hoặc Relay
scripts/local-streaming.sh logs notifier
scripts/local-streaming.sh logs relay

# Dừng hệ thống
scripts/local-streaming.sh down
```

### 4.2. Khởi động bằng Docker Compose
Trong `docker-compose.dev.yml`:
- Topic `alerts.v1` (retention 7 ngày) và `alerts.discord.dlq.v1` (retention 30 ngày) được tự động tạo.
- Container `discord-notifier` được mount persistent volume `notifier-data` chứa file SQLite ledger `delivery_ledger.sqlite3`.

---

### 4.3. Chạy trên Kubernetes bằng dữ liệu simulator

Cluster chạy bằng dữ liệu giả lập: `simulator` tự sinh 60 ngày giao dịch, `rpc-ingester` để `replicas: 0`,
`alert-relay` và `discord-notifier` đều ở chế độ `replay`. Giao dịch trong tin là giả dù tên quỹ và ví là thật,
nên chỉ gửi vào channel thử nghiệm.

```bash
# .env: DISCORD_BOT_TOKEN, DISCORD_CHANNEL_ID, DISCORD_ENABLED, NOTIFICATION_DRY_RUN
./scripts/build-images.sh
./scripts/cluster-up.sh
kubectl -n smart-money logs deploy/discord-notifier -f
```

`cluster-up.sh` tạo Secret `discord-credentials` và ConfigMap `discord-config` từ `.env`. Thiếu token hoặc ConfigMap
thì notifier ở dry-run. Consumer group và ledger tách theo `dry-run` / `send`, nên chạy thử không chặn lần gửi thật.
Đổi `.env` sau khi đã chạy thì chạy lại `cluster-up.sh` rồi `kubectl -n smart-money rollout restart deploy/discord-notifier`.

Ở `SIM_SPEED=600`, 60 ngày dữ liệu phát xong trong khoảng 12 phút, gần giới hạn 10 tin/phút. Alert `RpcIngesterDown`
sẽ bật vì `rpc-ingester` đang tắt; đây là trạng thái mong muốn khi chạy simulator.

## 5. Quy trình Rollout và Rollback

### Thứ tự Rollout an toàn:
1. **Kiểm tra schema & topic:** Đảm bảo Kafka đã có topic `alerts.v1` và `alerts.discord.dlq.v1`.
2. **Khởi động Spark Alert Relay:** Đọc Change Data Feed từ `gold/alerts` đẩy vào Kafka.
3. **Chạy Notifier ở chế độ Dry-Run:** `NOTIFICATION_DRY_RUN=true`. Quan sát ledger ghi nhận trạng thái và log mô phỏng.
4. **Bắn test message:** Dùng `python -m smplatform.notifications send-test` xác nhận Discord channel hiển thị đúng format.
5. **Kích hoạt gửi thật:** Đặt `NOTIFICATION_DRY_RUN=false` và `DISCORD_ENABLED=true`. Khởi động với `DISCORD_SEVERITIES=CRITICAL` trước, sau đó mở rộng sang `HIGH` khi lưu lượng ổn định.

### Quy trình Rollback:
- Khi Discord gặp sự cố hoặc cần dừng khẩn cấp:
  - Tạm thời đặt `DISCORD_ENABLED=false` hoặc tắt tiến trình Notifier.
  - **Không xóa file SQLite ledger** hoặc **Kafka checkpoints**: Kafka sẽ tiếp tục giữ backlog tin nhắn trong 7 ngày. Spark pipeline tạo Gold vẫn hoạt động độc lập bình thường.
  - Khi sửa xong cấu hình, bật lại Notifier. Hệ thống tự động lọc các alert quá hạn (`MAX_EVENT_AGE_SECONDS`) thành `skipped (stale)` mà không flood hàng loạt tin cũ vào channel.

---

## 6. Xử lý Sự cố & Đối soát dữ liệu (Troubleshooting)

### 6.1. Discord trả về lỗi 429 (Rate Limit)
- **Hành vi hệ thống:** Notifier đọc header `Retry-After`, tự động tính toán thời gian `next_attempt_at` và chuyển trạng thái record thành `retry`. Tiến trình không crash.

### 6.2. Discord trả về lỗi 401 (Unauthorized) hoặc 403 (Missing Permissions)
- **Hành vi hệ thống:** Notifier tự động tạm dừng điều phối (`is_paused = True`), ghi nhận cảnh báo `CRITICAL`.
- **Khắc phục:** Kiểm tra lại `DISCORD_BOT_TOKEN` và quyền của bot trong channel mục tiêu, sau đó restart tiến trình.

### 6.3. Trạng thái `uncertain` (Timeout sau khi gửi)
- Nếu Discord không kịp phản hồi HTTP trong timeout nhưng có thể đã nhận được bản ghi, record được đánh dấu `uncertain`.
- Tra cứu bảng `delivery_ledger` bằng lệnh:
  ```sql
  SELECT delivery_key, alert_id, nonce, last_attempt_at, last_error
  FROM delivery_ledger
  WHERE status = 'uncertain';
  ```
- Kiểm tra thủ công trên Discord channel xem tin nhắn đã xuất hiện chưa.

### 6.4. Xử lý Dead Letter Queue (DLQ)
- Các bản ghi lỗi định dạng payload hoặc thử lại quá 8 lần được đưa vào `dlq_outbox` và bắn lên Kafka topic `alerts.discord.dlq.v1`.
- Xem các bản ghi DLQ:
  ```sql
  SELECT id, delivery_key, reason, error_detail, created_at, published_at
  FROM dlq_outbox;
  ```
