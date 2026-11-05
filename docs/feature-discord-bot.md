# Tổng quan nhánh `feature/discord_bot`

Cập nhật: 2026-11-05. Nhánh tách từ commit `21872d8`. Toàn bộ thay đổi dưới đây **chưa commit**.

Tài liệu liên quan: [kế hoạch](../tasks/discord-notifications-plan.md) · [runbook vận hành](discord-notifications-runbook.md).

## 1. Mục tiêu

Tự động gửi cảnh báo Whale-to-Exchange lên một channel Discord: quỹ hoặc market maker chuyển từ 1 triệu USD lên sàn.
Bot phải chịu được lỗi mạng, restart và chạy lại lô Spark mà không mất hoặc gửi trùng tin.

Ngoài phạm vi: cảnh báo NetFlow, báo cáo định kỳ, slash command, nhiều channel.

## 2. Luồng dữ liệu

```text
Giao dịch → Kafka transfers.v1 → Spark → Delta gold/alerts
          → Alert relay (đọc CDF) → Kafka alerts.v1
          → Notifier + ledger SQLite → Discord
                                     ↘ Kafka alerts.discord.dlq.v1 (tin lỗi vĩnh viễn)
```

## 3. Đã code gì

### 3.1. Luồng sự kiện

| File | Nội dung |
|---|---|
| `platform/src/smplatform/core/alert_event.py` | Contract `AlertEventV1`, `alert_id` SHA-256 và delivery key |
| `platform/src/smplatform/processing/streaming/alert_relay.py` | Spark job đọc Delta CDF của Gold, ghi `alerts.v1`, checkpoint riêng |
| `platform/src/smplatform/processing/common/gold.py` | Bật CDF cho bảng alert, thêm `reconcile_alerts` |
| `platform/src/smplatform/processing/streaming/pipeline.py` | Sửa đường retry khi lô đã ghi Silver |

### 3.2. Notifier (`platform/src/smplatform/notifications/`)

| File | Vai trò |
|---|---|
| `consumer.py` | Đọc Kafka, kiểm tra contract, ghi ledger rồi mới commit offset |
| `worker.py` | Vòng lặp gửi, retry, tạm dừng khi 401/403, đẩy DLQ |
| `ledger.py` | SQLite lưu trạng thái `pending`, `sending`, `sent`, `retry`, `uncertain`, `skipped`, `dead` |
| `policy.py` | Lọc theo chế độ, USD, mức độ, token, thực thể, độ cũ |
| `formatter.py` | Tạo embed tiếng Việt, tắt mọi ping |
| `discord_client.py` | Gọi REST API, xử lý rate limit, che token trong log |
| `config.py`, `metrics.py`, `__main__.py` | Cấu hình, metric Prometheus, CLI `run`, `validate-config`, `preview`, `send-test` |

### 3.3. Hạ tầng và công cụ

| Phần | Thay đổi |
|---|---|
| `docker-compose.dev.yml` | Thêm topic `alerts.v1`, `alerts.discord.dlq.v1`, service `discord-notifier` |
| `scripts/local-streaming.sh` | Thêm relay, notifier; tự nạp `.env`, biến trong shell được ưu tiên |
| `infra/k8s/base/app/alert-relay.yaml` | SparkApplication mới cho relay |
| `infra/k8s/base/app/discord-notifier.yaml` | Deployment 1 replica, PVC ledger, `fsGroup`, tách dry-run và gửi thật |
| `infra/k8s/base/jobs/kafka-topics.yaml` | Tạo hai topic mới |
| `scripts/lib/secrets.sh` | Tạo Secret `discord-credentials` và ConfigMap `discord-config` từ `.env` |
| `infra/versions.env`, overlay, Helm Airflow | Tăng tag `platform:0.2.0-3`, `spark-jobs:0.3.0-3` |
| `platform/pyproject.toml` | Thêm nhóm thư viện `notify` |
| `kaggle/` | Notebook và script demo không cần Docker |

Test mới nằm trong `platform/tests/`: `test_alert_event`, `test_alert_relay`, `test_delivery_ledger`, `test_discord_client`,
`test_discord_formatter`, `test_notification_flow`, `test_notification_policy`, `test_notification_worker`; `test_gold_spark` có thêm test CDF và retry.

## 4. Vì sao làm như vậy

| Quyết định | Lý do |
|---|---|
| Relay đọc CDF của Gold thay vì ghi Kafka ngay trong lô Spark | Lô chạy lại sau khi Silver đã commit có thể thấy `new` rỗng và bỏ qua bước ghi Kafka, làm mất alert |
| Không polling `/api/v1/alerts` | API có giới hạn và phân trang theo thời gian, dễ sót dữ liệu đến trễ |
| Discord nằm ngoài `foreachBatch` | Discord lỗi không được làm dừng pipeline tạo Gold |
| Ghi ledger trước khi commit offset | Crash giữa chừng thì đọc lại, ledger chống trùng theo delivery key |
| Tách đọc Kafka và gửi tin | Một tin lỗi không chặn cả hàng đợi, khác với cách gửi ngay trong vòng đọc |
| Phân loại lỗi 400, 401/403, 429, 5xx, timeout | Mỗi loại cần xử lý khác nhau; thử lại vô hạn sẽ kẹt khi token sai |
| Một replica, chiến lược `Recreate` | SQLite chỉ an toàn với một tiến trình ghi |
| `source_mode` trong từng alert | Không để dữ liệu giả lập bị hiểu là tín hiệu thật |
| Tách consumer group và ledger theo dry-run/send | Dry-run đánh dấu `sent`, dùng chung sẽ chặn lần gửi thật |
| Biến trong shell ưu tiên hơn `.env` | Nếu không, `NOTIFICATION_DRY_RUN=true` bị ghi đè và thành gửi thật |
| `enable_cdf` chỉ ALTER khi CDF chưa bật | ALTER mỗi lần khởi động tạo commit metadata, có thể xung đột với MERGE đang chạy |
| Tăng tag image | Pod dùng `IfNotPresent`, giữ tag cũ có thể chạy image chưa có notifier |
| Kaggle dùng Python 3.12 riêng và tải sẵn jar | Kaggle là Python 3.13, không có Docker; `stream` và `relay` không phải tranh nhau tải jar |

## 5. Trạng thái kiểm chứng

| Hạng mục | Kết quả |
|---|---|
| Test notifications | 30 test qua, dùng HTTP giả |
| Test `enable_cdf` | 2 test qua, dùng Spark giả |
| Gửi tin thật bằng `send-test` | Đạt: Discord trả `200 OK`, token và quyền đúng |
| Luồng notifier với 101 alert giả lập | Đạt ở dry-run, không qua Kafka và Spark |
| Kaggle: Java, Kafka, simulator, poller, notifier | Chạy được |
| Kaggle: Spark | **Lỗi** `JAVA_GATEWAY_EXITED` ở bản trước; bản đã sửa chưa chạy lại |
| Toàn bộ luồng Gold → relay → Kafka → Discord | **Chưa kiểm chứng** |
| Manifest k8s | Parse được; chưa build bằng kustomize, chưa deploy |

## 6. Việc còn mở

**Phải quyết định trước khi deploy máy chính.** Máy chính chạy cả simulator và live, nhưng k8s base đang đặt cho riêng simulator:

- `rpc-ingester` đang `replicas: 0`, nên không có dữ liệu live. Khi bật lại cần `INFURA_API_KEY`, nếu không deployment sẽ kẹt.
- Relay và notifier cố định `replay`, nên alert live sẽ bị gắn sai nhãn.
- Hai nguồn cùng ghi `transfers.v1`. Giao dịch có trường `source` nhưng trường này chưa được đưa vào bảng alert.
- Hướng đề xuất: đưa `source` vào alert và tách channel, tin giả lập vào channel thử nghiệm, tin live vào channel chính.

**Lỗi đã biết trong notifier:**

- `is_paused` không tự tắt, phải restart bot sau lỗi 401/403.
- Tin `uncertain` hoặc tin đang `sending` lúc crash không được tự xử lý lại.
- Bản ghi sai schema chỉ được ghi log rồi bỏ qua, không vào DLQ.

**Khác:**

- `reconcile_alerts` đã có nhưng chưa có lệnh nào gọi.
- `tasks/discord-notifications-plan.md` đánh dấu hoàn tất nhiều mục ở trên, nên cần cập nhật lại.
- Bot Telegram ở `origin/dungnd` (`4fdcb87`) chưa được tích hợp. Nó dùng `alerts.v1` với schema khác và có `publish_alerts` riêng, nên không thể merge thẳng. Đề xuất cho nó đọc `AlertEventV1` từ relay.

## 7. Lưu ý khi commit

- Không commit: `.env`, `delivery_ledger.sqlite3`, `kaggle/smart-money-code.zip`, `.test-tmp-discord-flow-*`.
- Kiểm tra `config/accounts.csv` (khoảng 12 MB) có cần vào repo không.
- Dữ liệu demo có tên quỹ và ví thật nhưng giao dịch giả, chỉ dùng channel thử nghiệm.

## 8. Cách chạy

- **Demo trên Kaggle:** import `kaggle/bot_test.ipynb`, thêm `smart-money-code.zip` làm dataset, bật Internet.
- **Local Linux/WSL:** xem mục 4.1 của runbook.
- **Kubernetes:** xem mục 4.3 của runbook, sau khi quyết định xong mục 6.
