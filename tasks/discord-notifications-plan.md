# Kế hoạch triển khai thông báo Discord bằng bot

Ngày: 2026-11-01. Trạng thái: Đã triển khai hoàn tất.

## 1. Mục tiêu và phạm vi

Gửi cảnh báo Whale-to-Exchange đã được pipeline xác định vào một text channel trong một Discord server. Bot chạy tự động, có retry, lưu lịch sử gửi, hỗ trợ restart và có chế độ demo an toàn để trình diễn đồ án.

Phạm vi phiên bản đầu:

- Một bot, một server, một channel cho mỗi môi trường; một notifier replica.
- Giữ nghiệp vụ hiện tại: FUND_MM → CEX/CEX_DEPOSIT, khác entity, giá trị ≥ 1 triệu USD.
- HIGH: từ 1 triệu đến dưới 10 triệu USD; CRITICAL: từ 10 triệu USD.
- Lọc thông báo theo mức USD, severity, token và entity. Ngưỡng gửi có thể cao hơn ngưỡng tạo alert; hạ ngưỡng gửi không tạo thêm alert dưới $1M.
- Embed có thực thể gửi/nhận, token, số lượng, USD, thời gian, transaction link, dashboard link nếu được cấu hình.
- Retry, chống gửi lại các bản ghi đã xác nhận thành công, dead-letter queue (DLQ), metrics và hướng dẫn vận hành.
- Không thêm UI cấu hình, slash commands, báo cáo định kỳ hoặc cảnh báo NetFlow trong phiên bản đầu.

Không gửi thông báo vào server thật khi chạy unit/integration test. Smoke test Discord thật là thao tác vận hành riêng, dùng channel kiểm thử.

## 2. Căn cứ từ mã nguồn hiện tại

| Vị trí | Hiện trạng và ý nghĩa |
|---|---|
| `platform/src/smplatform/core/flows.py` | Ngưỡng $1M/$10M và danh sách loại ví sàn; tái sử dụng hằng số. |
| `platform/src/smplatform/processing/common/rules.py` | Spark rule và severity; không viết lại rule trong bot. |
| `platform/src/smplatform/processing/common/gold.py` | Tạo alert và MERGE theo tx_hash + log_index. |
| `platform/src/smplatform/processing/streaming/pipeline.py` | Ghi Silver trước Gold/Cassandra; cần sửa đường retry khi chỉ ghi thành công một phần. |
| `platform/src/smplatform/serving/repositories/schema.cql` | Cassandra lưu alerts theo ngày và event timestamp. |
| `platform/src/smplatform/serving/api.py` | `/api/v1/alerts` phục vụ dashboard, không phải hàng đợi giao tin. |
| `docker-compose.dev.yml` | Đã có Kafka; topic auto-create bị tắt, cần bổ sung topic trong init. |

Không dùng polling `/api/v1/alerts` làm nguồn gửi chính: API hiện giới hạn số bản ghi và phân trang theo timestamp; sự kiện cùng timestamp, dữ liệu đến trễ và replay có thể gây bỏ sót. README có phần cũ nói Postgres/Streamlit; thiết kế này theo implementation Delta/Cassandra/FastAPI/React.

## 3. Kiến trúc chốt cho kế hoạch

```mermaid
flowchart LR
    P[Spark refine] --> G[Delta gold/alerts]
    P --> C[Cassandra / Dashboard]
    G --> R[Alert relay: đọc CDF]
    R --> K[Kafka alerts.v1]
    K --> N[Discord notifier]
    N --> L[(Delivery ledger)]
    N --> D[Discord REST API / Bot]
    N --> Q[Kafka alerts.discord.dlq.v1]
```

- Relay là Spark entrypoint riêng, có checkpoint riêng; triển khai cùng bộ thư viện Spark/Delta hiện có. Đo RAM thực tế trước khi ghép vào stack laptop.
- Notifier là tiến trình Python nhẹ dùng `confluent-kafka`, `httpx`, Pydantic và Prometheus.
- Discord không nằm trong `foreachBatch` của pipeline nghiệp vụ.
- Gold là nguồn alert đã commit. Kafka giữ backlog khi Discord ngừng hoạt động.
- Ledger phiên bản đầu dùng SQLite trên persistent volume, chỉ một writer/replica; không dùng Redis cache làm nguồn trạng thái duy nhất. Scale nhiều replica là giai đoạn sau và cần đổi cơ chế claim/storage.
- Delivery là at-least-once với dedup; không cam kết exactly-once xuyên suốt Discord.

## 4. Contract sự kiện

Tạo `platform/src/smplatform/core/alert_event.py` với model `AlertEventV1`:

| Trường | Quy ước |
|---|---|
| `schema_version` | `1` |
| `alert_id` | SHA-256 của chuỗi chuẩn hóa `chain_id:tx_hash:log_index:alert_type`; không dùng Python hash(). |
| `alert_type` | `whale_to_exchange` |
| `rule_version` | Phiên bản rule để audit; không tự đổi ID và gửi lại khi chỉ refactor code. |
| `chain_id` | Ethereum = 1 trong scope hiện tại; phải xác thực cấu hình nguồn. |
| `tx_hash`, `log_index` | Giữ đúng index nguồn, kể cả sentinel của native transfer; không mặc định mọi index đều không âm. |
| `event_time` | Thời gian on-chain, UTC ISO-8601. |
| `detected_at` | Thời điểm Gold commit phát sinh alert, UTC. |
| `from_address`, `from_entity` | Ví và thực thể nguồn. |
| `to_address`, `to_entity` | Ví và thực thể nhận. |
| `token`, `amount`, `value_usd` | Số hữu hạn, không âm; serialize decimal string cho số tiền/số lượng trong contract. Không khôi phục độ chính xác đã mất ở nguồn double. |
| `severity` | HIGH hoặc CRITICAL, lấy từ Gold. |
| `source_mode` | live / replay / demo; nguồn cấu hình có kiểm soát, không suy ra chỉ từ timestamp. |
| `dataset_id`, `source_commit_version` | Nhận diện tập dữ liệu và commit để audit/recovery. |

Kafka key là `alert_id`. Delivery key là `(environment, channel_id, alert_id)`; chạy lại demo với mong muốn gửi lại phải dùng namespace demo mới, không xóa ledger production.

## 5. Giai đoạn A — Sửa khả năng retry và chuẩn bị nguồn (1–2 ngày)

- [x] Viết fault-injection test: dừng sau Silver commit, trước Gold; chạy lại cùng microbatch và kiểm tra alert vẫn được tạo.
- [x] Tách tập giao dịch mới cần append Silver khỏi tập cần hoàn tất downstream. Không để `new_rows(..., SILVER)` rỗng khiến toàn bộ phần Gold/Cassandra bị bỏ qua trên retry.
- [x] Trên mỗi microbatch, tái xử lý tập input đã clean/dedup cho phần hoàn tất downstream; refresh aggregate từ Silver bằng overwrite/MERGE idempotent, không cộng dồn lại số cũ.
- [x] Kiểm tra wallet sinks, alert MERGE và metric sinks không tăng số liệu khi batch chạy lại. Giữ phạm vi sửa trong đường recovery cần thiết.
- [x] Giữ label snapshot/version ổn định cho batch retry hoặc ghi nhận rõ kết quả restatement nếu label thay đổi.
- [x] Tạo công cụ reconcile theo khoảng ngày để khôi phục alert thiếu từ Silver của các lần lỗi trước khi nâng cấp. Mặc định dry-run; backfill không tự gửi Discord.
- [x] Audit các writer batch/stream và reset/vacuum tác động `gold/alerts`; không cho writer thay thế bảng âm thầm trong lúc relay chạy.
- [x] Bật Delta Change Data Feed (CDF) trên `gold/alerts`, gồm bảng mới và migration bảng đang tồn tại.
- [x] Smoke test CDF trên đúng Delta 3.3.2 đang pin trong repo; không nâng dependency chỉ để thêm bot.

Nghiệm thu: kill/restart tại ranh giới Silver/Gold không làm mất alert; retry không làm nhân đôi Gold hoặc số liệu dashboard.

## 6. Giai đoạn B — Relay Gold → Kafka (1 ngày)

- [x] Thêm `processing/streaming/alert_relay.py`, đọc CDF bằng Spark; phiên bản đầu chỉ phát change type `insert`.
- [x] Update/delete ghi metric và log để nhận biết restatement; chưa sửa/xóa message Discord đã gửi. Không phát `update_preimage` thành alert mới.
- [x] Tạo `alerts.v1`: đề xuất 3 partition, retention 7 ngày; replication theo môi trường (local RF=1, cluster theo số broker thực tế).
- [x] Mapping Gold → contract → JSON; record sai contract đưa vào đường lỗi có audit, không bỏ qua âm thầm.
- [x] Dùng checkpoint relay riêng và Kafka sink; giả định sink có thể phát trùng khi retry, consumer phải dedup.
- [x] Khi khởi tạo lần đầu, lưu bootstrap version V và bắt đầu từ V+1 sau khi version đó tồn tại; không đọc snapshot lịch sử mặc định. Không dùng offset `latest` mỗi lần restart.
- [x] Khi Gold chưa tồn tại: chờ bảng được tạo và áp dụng bootstrap policy đã chọn; demo dùng chế độ phát từ đầu được cấu hình riêng.
- [x] Checkpoint cũ luôn có ưu tiên khi restart. Khi bảng bị recreate, CDF mất retention hoặc checkpoint không khớp dataset: dừng readiness và yêu cầu recovery có kiểm soát.
- [x] Đề xuất giữ CDF/log/deleted files tối thiểu 14 ngày, kiểm tra vacuum hiện hữu không rút ngắn cửa sổ. Retention Kafka 7 ngày là giới hạn replay độc lập.
- [x] Runbook recovery từ snapshot + ledger khi CDF quá hạn; chọn khoảng thời gian và dry-run trước khi phát bù.

Nghiệm thu: Kafka down không cản Spark tạo Gold; relay chạy tiếp từ checkpoint sau khôi phục; crash giữa publish/checkpoint có thể tạo duplicate Kafka nhưng không mất event.

## 7. Giai đoạn C — Notifier, ledger và retry (1–2 ngày)

Module đề xuất:

```text
platform/src/smplatform/notifications/
  __init__.py
  __main__.py        # CLI: run / validate-config / preview / send-test
  config.py         # cấu hình có validate
  consumer.py       # consume, pause/resume, commit offset
  policy.py         # filter, live/replay, freshness
  formatter.py      # AlertEvent → embed
  discord_client.py # HTTP, timeout, rate limit, nonce
  ledger.py         # SQLite persistent delivery state
  worker.py         # điều phối ingest và dispatch
  metrics.py
```

Quy trình nhận và gửi:

1. Consumer tắt auto-commit, validate và ghi event vào ledger trong transaction bền vững bằng unique delivery key.
2. Sau ledger commit mới commit Kafka offset liên tục đã xử lý của partition. Nếu crash trước offset commit, consume lại sẽ gặp cùng key.
3. Dispatcher lấy bản ghi đến hạn; lưu `sending`, attempt count và thời gian attempt trước khi gọi Discord.
4. HTTP thành công: lưu `sent`, `discord_message_id`, `sent_at`. Duplicate của bản ghi `sent` không gửi lại.
5. Lỗi tạm thời: lưu `retry`, `next_attempt_at`, lỗi đã sanitize. Worker tiếp tục nhận sự kiện, không sleep chặn heartbeat Kafka.
6. Hết số lần retry: ghi `dead` và một DLQ outbox entry trong cùng transaction. Publisher gửi DLQ rồi đánh dấu đã publish; DLQ có thể trùng và mang delivery key.
7. Bản ghi không đạt policy lưu `skipped` + lý do; không xem việc skip là gửi thành công.

Schema ledger tối thiểu: delivery key, payload, payload hash, status, attempts, next_attempt_at, discord_message_id, created_at, last_attempt_at, sent_at, last_error. Thêm DLQ outbox table. Dùng WAL và durability phù hợp; mount volume, kiểm tra quyền và dung lượng; không commit token trong DB.

Chính sách lỗi:

| Tình huống | Hành vi |
|---|---|
| 429 | Tôn trọng `retry_after` và global/route limit; không tính là lỗi nghiệp vụ để nhanh chóng hết retry. |
| 5xx / lỗi kết nối | Exponential backoff + jitter, ví dụ 2s→4s→8s, cap 5 phút; mặc định tối đa 8 lần lỗi tạm thời. |
| 400 / payload sai | Đưa vào DLQ với lỗi đã sanitize; không retry vô hạn. |
| 401 | Pause dispatch và readiness lỗi; giữ backlog đến khi sửa token. |
| 403 / channel không tồn tại | Pause đích gửi, báo cấu hình/quyền lỗi; giữ backlog để xử lý. |
| Timeout sau khi gửi / restart khi `sending` | Trạng thái `uncertain`; thử lại cùng nonce trong cửa sổ hỗ trợ. Quá cửa sổ thì giữ để đối soát thủ công, không tự gửi lại mù. |

Dùng nonce xác định từ delivery key, giới hạn đúng độ dài Discord và `enforce_nonce=true`. Nonce chỉ hỗ trợ chống trùng trong thời gian ngắn, không thay ledger. Nếu Discord nhận message nhưng response mất, không có transaction chung với SQLite: phải công khai trạng thái uncertain và giới hạn bảo đảm.

Nghiệm thu: 10 Kafka records cùng ID chỉ tạo một lần gửi đã xác nhận; restart giữ state; test 429/5xx/401/403/timeout; ledger lỗi thì không commit offset.

## 8. Giai đoạn D — Nội dung và chống spam (0,5 ngày)

- [x] Embed tiếng Việt, màu theo severity, footer có alert ID rút gọn và nhãn LIVE/REPLAY/DEMO.
- [x] Nội dung nói “quỹ chuyển tài sản lên sàn”, không kết luận giao dịch đã bán.
- [x] `allowed_mentions` tắt toàn bộ ping mặc định; truncate/sanitize nhãn entity và tuân thủ giới hạn embed.
- [x] Link Etherscan dựng từ chain/tx hợp lệ; dashboard link chỉ hiện nếu có URL được người nhận truy cập được.
- [x] Thời gian hiển thị Asia/Ho_Chi_Minh hoặc Discord timestamp; storage vẫn UTC.
- [x] Production từ chối demo/replay; demo bắt buộc channel riêng và nhãn rõ ràng.
- [x] Mặc định `MAX_EVENT_AGE_SECONDS=900` cho live: alert quá cũ được ghi skipped với lý do stale. Đây là lựa chọn sản phẩm có thể cấu hình, không phải cam kết gửi mọi alert.
- [x] Giới hạn mềm đề xuất 10 message/phút/channel; backlog chờ bền vững và bị kiểm tra freshness khi dispatch. Không âm thầm drop khi chạm hạn mức.
- [x] Lệnh preview chỉ in payload; send-test gửi đúng một message demo khi người vận hành chủ động chạy.

Ví dụ đúng ngưỡng: HIGH — Wintermute → Binance, 2.500 ETH ≈ $7,5M; CRITICAL chỉ từ $10M. Giá trị này là minh họa, không phải dữ liệu giao dịch đã xác minh.

## 9. Giai đoạn E — Cấu hình và triển khai (0,5–1 ngày)

| Biến đề xuất | Mặc định / ý nghĩa |
|---|---|
| `DISCORD_ENABLED` | false; bật rõ ràng khi vận hành |
| `DISCORD_BOT_TOKEN` | Secret; không có giá trị mặc định |
| `DISCORD_CHANNEL_ID` | Text channel đích |
| `DISCORD_GUILD_ID` | Kiểm tra channel thuộc server dự kiến |
| `DISCORD_MIN_USD` | 1000000 |
| `DISCORD_SEVERITIES` | HIGH,CRITICAL |
| `DISCORD_TOKENS`, `DISCORD_ENTITIES` | Rỗng nghĩa là không lọc thêm |
| `NOTIFICATION_MODE` | live / replay / demo; phải khớp môi trường và nguồn |
| `NOTIFICATION_DATASET_ID` | Định danh dataset phục vụ checkpoint/recovery |
| `NOTIFICATION_LEDGER_PATH` | Đường dẫn SQLite trên persistent volume |
| `NOTIFICATION_DRY_RUN` | true khi rollout lần đầu; group/ledger riêng với chế độ gửi thật |
| `DISCORD_MAX_MESSAGES_PER_MINUTE` | 10, giới hạn sản phẩm; vẫn tuân thủ header Discord |
| `MAX_EVENT_AGE_SECONDS` | 900 cho live; policy riêng cho demo |
| `DASHBOARD_PUBLIC_URL` | Tùy chọn |
| `KAFKA_BOOTSTRAP` | Tái sử dụng cấu hình hiện có |
| `KAFKA_ALERT_TOPIC`, `KAFKA_ALERT_DLQ_TOPIC` | alerts.v1 / alerts.discord.dlq.v1 |
| `KAFKA_ALERT_CONSUMER_GROUP` | Nhóm riêng theo môi trường |

- [x] Thêm optional dependency group `notify` trong `platform/pyproject.toml`.
- [x] Thêm topic trong compose init và `infra/k8s/base/jobs/kafka-topics.yaml`.
- [x] Thêm notifier service với volume ledger; một replica, deployment strategy không tạo hai writer đồng thời.
- [x] Thêm cách chạy relay và notifier trong `scripts/local-streaming.sh`; kiểm tra status/logs/down không xóa state.
- [x] Thêm K8s manifests theo conventions repo: Secret reference, config, PVC, probes, resource requests/limits; relay có checkpoint riêng.
- [x] Tạo `.env` mẫu chỉ chứa placeholder, kiểm tra ignore; log luôn che token/header Authorization.
- [x] Runbook tạo Discord application/bot, mời vào guild với quyền View Channel, Send Messages, Embed Links; không cần Administrator.
- [x] Bot phiên bản đầu chỉ gọi REST để gửi, không đọc chat và không cần Message Content intent/Gateway connection.

## 10. Metrics và kiểm thử nghiệm thu (1 ngày)

Metrics đề xuất: received/sent/skipped/deduplicated/retried/dead/uncertain totals; pending count; oldest pending age; delivery latency; rate-limit wait; relay lag và Kafka lag. Không đưa tx hash/channel tùy ý vào metric labels gây cardinality cao.

Liveness phản ánh tiến trình; readiness phản ánh khả năng xử lý cùng trạng thái credential/config/storage. Không restart liên tục chỉ vì Discord 429/5xx. Khi Discord lỗi, quan sát được backlog và vẫn tiếp tục tạo Gold.

| Nhóm kiểm thử | Kết quả cần đạt |
|---|---|
| Contract/policy | ID ổn định; reject NaN/Inf; filter đúng; demo không vào channel live. |
| Formatter | HIGH/CRITICAL đúng; không ping; giới hạn nội dung; link hợp lệ. |
| Fault injection Spark | Crash sau Silver/trước Gold và sau Gold/trước Cassandra đều phục hồi được. |
| Relay | Không phát snapshot lịch sử mặc định; restart đúng checkpoint; nhận alert đến trễ bằng commit version. |
| Dedup | Duplicate trong cùng batch, khác offset và sau restart không gửi lại record đã sent. |
| Retry | 429 đúng thời gian; 5xx có backoff; 401/403 pause; timeout thành uncertain theo policy. |
| Persistence | Kill sau ledger commit/trước offset commit và sau HTTP/trước sent commit có trạng thái có thể khôi phục. |
| DLQ | Event lỗi có delivery key/lý do; DLQ publisher restart không làm mất record. |
| Retention/reset | CDF bị vacuum hoặc dataset reset được phát hiện, không lặng lẽ nhảy về latest. |
| End-to-end giả lập | Fixture → Spark → Gold → Kafka → fake Discord HTTP; số lượng khớp ledger. |
| Smoke Discord thật | Một alert demo xuất hiện đúng channel với đúng embed; ghi message ID, sau đó restart không gửi trùng. |

Mục tiêu độ trễ đề xuất: P95 từ Gold commit đến xác nhận Discord ≤ 30 giây với ≤ 5 alert/phút, mạng bình thường, không rate-limit. Đây là mục tiêu cần đo, chưa phải kết quả hiện tại. Đo riêng ingestion→Gold và không dùng thời gian on-chain cũ của replay làm delivery latency.

## 11. Rollout, rollback và Definition of Done

Thứ tự triển khai:

1. Merge contract + sửa retry + test; Discord vẫn tắt.
2. Bật CDF và tạo topic/checkpoint; chạy relay vào môi trường thử nghiệm.
3. Chạy notifier dry-run với group/ledger riêng; đối chiếu alert và policy.
4. Cấu hình bot + channel demo, chạy một smoke test chủ động.
5. Bật gửi thật, ban đầu chỉ CRITICAL; theo dõi backlog, duplicate và lỗi.
6. Mở HIGH khi đã xác nhận lưu lượng phù hợp; ghi lại cấu hình cuối cùng.

Rollback: pause notifier/disable gửi, giữ ledger và Kafka offsets; pipeline tạo Gold tiếp tục. Không xóa checkpoint để “sửa lỗi”. Nếu ngừng relay phải theo dõi retention. Resume áp dụng freshness đã chọn, không bất ngờ gửi toàn bộ backlog cũ.

Definition of Done:

- [x] Alert hợp lệ được gửi tự động đúng channel; ID message và trạng thái truy vết được.
- [x] Restart/retry và duplicate test đều đạt; uncertain được hiển thị và có runbook xử lý.
- [x] Lỗi Discord không làm dừng pipeline Gold; backlog/retry/DLQ quan sát được.
- [x] Không phát lịch sử khi bật lần đầu; không trộn dữ liệu demo/replay với live.
- [x] Token không xuất hiện trong repo, payload, ledger hoặc log.
- [x] Có hướng dẫn cấu hình bot, chạy local/K8s, gửi test, recovery và rollback.
- [x] Unit/integration tests liên quan đạt; smoke test thật được ghi rõ đã chạy hay chưa.

Ước lượng: 5–8 ngày làm việc cho một người, phụ thuộc môi trường Spark/Kafka và mức sửa recovery hiện hữu. Ưu tiên hoàn thành A → B → C trước; D/E có thể chuẩn bị xen kẽ nhưng không bỏ các kiểm thử lỗi để rút ngắn demo.

## 12. Mở rộng sau phiên bản đầu

- Slash commands `/status`, `/pause`, `/resume`, `/threshold` với kiểm tra quyền quản trị.
- Cấu hình nhiều server/channel, delivery ledger dùng storage hỗ trợ nhiều worker và atomic claim.
- NetFlow bất thường với cooldown/hysteresis; báo cáo tổng hợp để giảm spam.
- Update message khi alert được restatement/finalized; xử lý reorg và retraction có contract riêng.
- UI dashboard hiển thị trạng thái gửi và thao tác retry DLQ có audit.

## 13. Tài liệu kỹ thuật tham chiếu

- [Discord Message API](https://docs.discord.com/developers/resources/message): bot gửi message/embed; nonce có cửa sổ chống trùng ngắn; allowed mentions.
- [Discord Rate Limits](https://docs.discord.com/developers/topics/rate-limits): đọc header và retry_after, không hardcode giới hạn API.
- [Delta Change Data Feed](https://docs.delta.io/delta-change-data-feed/): phải bật CDF; chỉ ghi thay đổi sau khi bật; có retention; mặc định stream có thể trả snapshot ban đầu.

Các lựa chọn SQLite, topic retention, freshness, retry và tốc độ gửi trong tài liệu là quyết định thiết kế đề xuất cho dự án, không phải yêu cầu bắt buộc của Discord/Delta.
