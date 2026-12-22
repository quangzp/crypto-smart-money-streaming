"""Danh mục 15 kịch bản của ``smplatform.lab``."""

from __future__ import annotations

from typing import Any

SCENARIOS: list[dict[str, Any]] = [
    {
        "id": "whale_alert",
        "group": "flow",
        "title": "Cảnh báo quỹ nạp sàn",
        "summary": (
            "Gửi một giao dịch giả lập: quỹ chuyển 5.000 ETH lên sàn, đi qua Kafka và Spark."
        ),
        "expect": (
            "Cảnh báo CRITICAL xuất hiện trong vòng 60 giây. "
            "Giao dịch gắn nhãn thử nghiệm, không tính vào số liệu."
        ),
        "duration": "khoảng 30 giây",
        "steps": [
            ("create", "Tạo giao dịch thử"),
            ("send", "Gửi vào Kafka"),
            ("detect", "Spark phát hiện"),
            ("verify", "Cảnh báo tới Kafka alerts.v1"),
        ],
    },
    {
        "id": "replay_day",
        "group": "flow",
        "title": "Phát lại dữ liệu 1 ngày",
        "summary": (
            "Đọc lại 1 ngày giao dịch gần nhất qua toàn bộ luồng: nguồn, Kafka, Spark, kho dữ liệu."
        ),
        "expect": "Số bản ghi khớp nhau ở từng chặng; dữ liệu đã có không bị ghi lần hai.",
        "duration": "khoảng 2 phút",
        "steps": [
            ("baseline", "Ghi lại số liệu trước khi chạy"),
            ("rewind", "Lùi vị trí đọc 1 ngày"),
            ("poller", "Nguồn → Kafka"),
            ("spark", "Kafka → Spark"),
            ("compare", "Kiểm tra kho dữ liệu"),
        ],
    },
    {
        "id": "daily_batch",
        "group": "flow",
        "title": "Job batch hằng ngày",
        "summary": "Airflow chạy job Spark phân tích ví và chỉ số trên toàn bộ kho dữ liệu.",
        "expect": "Cả 2 bước của job chạy xong.",
        "duration": "khoảng 20 phút",
        "steps": [
            ("trigger", "Gọi Airflow"),
            ("gold_wallets", "Phân tích ví"),
            ("analytics", "Phân tích chỉ số"),
        ],
    },
    {
        "id": "batch_finalize",
        "group": "flow",
        "title": "Batch đối soát và chốt số liệu",
        "summary": (
            "Airflow chạy lại từ dữ liệu gốc qua 9 bước, đối soát rồi chốt cảnh báo và chỉ số."
        ),
        "expect": "Cả 9 bước xong; cảnh báo chuyển từ tạm tính sang đã chốt.",
        "duration": "chưa đo trên AWS",
        "steps": [
            ("trigger", "Gọi Airflow"),
            ("prices", "Lấy giá"),
            ("ingest", "Lấy dữ liệu gốc"),
            ("bronze", "Nạp bronze"),
            ("silver", "Làm sạch thành silver"),
            ("gate", "Cổng kiểm tra chất lượng"),
            ("gold", "Tính gold"),
            ("publish", "Đưa lên Cassandra"),
            ("finalize", "Chốt cảnh báo và chỉ số"),
            ("verify", "Đối soát"),
        ],
    },
    {
        "id": "kafka_broker",
        "group": "fault",
        "title": "Tắt 1 Kafka broker khi đang ghi",
        "summary": "Ghi 30.000 bản ghi, tắt broker đang làm leader ở giữa chừng.",
        "expect": "Không mất bản ghi nào đã được xác nhận; broker tự trở lại và đủ 3 bản sao.",
        "duration": "khoảng 2 phút",
        "steps": [
            ("check_isr", "Kiểm tra đủ 3 bản sao"),
            ("produce", "Ghi 30.000 bản ghi"),
            ("kill", "Tắt broker leader"),
            ("recover", "Broker trở lại, đủ bản sao"),
            ("verify", "Đọc lại và đối chiếu"),
        ],
    },
    {
        "id": "kafka_quorum",
        "group": "fault",
        "title": "Mất 2/3 Kafka broker",
        "summary": "Tắt 2 broker cùng lúc rồi thử ghi.",
        "expect": (
            "Kafka từ chối ghi để không mất dữ liệu, rồi tự ghi lại được khi broker trở lại."
        ),
        "duration": "khoảng 1 phút",
        "steps": [
            ("produce", "Ghi 1.000 bản ghi khi đủ 3 broker"),
            ("kill", "Tắt 2 broker"),
            ("probe_rejected", "Thử ghi khi chỉ còn 1 broker"),
            ("recover", "Broker trở lại, ghi lại được"),
            ("verify", "Đọc lại và đối chiếu"),
        ],
    },
    {
        "id": "bad_source",
        "group": "fault",
        "title": "Nguồn gửi trùng và gửi sai",
        "summary": "Nguồn trả lỗi 500, gửi lại dữ liệu cũ, đảo thứ tự và chèn token giả.",
        "expect": (
            "Bản ghi giả vào hàng cách ly, bản ghi trùng bị loại, số liệu trên dashboard không đổi."
        ),
        "duration": "khoảng 3 phút",
        "steps": [
            ("baseline", "Ghi lại số liệu trước khi lỗi"),
            ("inject", "Bật lỗi ở nguồn"),
            ("poller", "Poller đọc lại và lọc"),
            ("spark", "Spark xử lý hết"),
            ("compare", "So sánh số liệu"),
        ],
    },
    {
        "id": "minio_node",
        "group": "fault",
        "title": "Mất 1/4 node lưu trữ MinIO",
        "summary": "Tắt 1 node khi đang ghi file liên tục.",
        "expect": "Vẫn đọc và ghi được; mọi file đã ghi thành công đều đọc lại đúng.",
        "duration": "khoảng 1 phút",
        "steps": [
            ("seed", "Ghi file mẫu"),
            ("kill", "Tắt 1 node MinIO"),
            ("io_during_outage", "Đọc và ghi khi mất node"),
            ("recover", "Node trở lại"),
            ("verify", "Đọc lại toàn bộ file"),
        ],
    },
    {
        "id": "cassandra_nodes",
        "group": "fault",
        "title": "Mất 1 rồi 2 node Cassandra",
        "summary": "Tắt lần lượt 2 trong 3 node, thử đọc và ghi ở mỗi bước.",
        "expect": (
            "Mất 1 node vẫn đọc ghi bình thường; "
            "mất 2 node thì mức QUORUM từ chối, mức ONE vẫn đọc được."
        ),
        "duration": "khoảng 2 phút",
        "steps": [
            ("seed", "Tạo dữ liệu mẫu"),
            ("kill_1", "Tắt node thứ nhất"),
            ("one_down", "Đọc ghi khi còn 2/3 node"),
            ("kill_2", "Tắt node thứ hai"),
            ("two_down", "Đọc ghi khi còn 1/3 node"),
            ("recover", "Đủ 3 node trở lại"),
        ],
    },
    {
        "id": "redis_master",
        "group": "fault",
        "title": "Redis master chết",
        "summary": "Tắt node master và giữ nó ở trạng thái tắt tới khi Sentinel bầu node khác.",
        "expect": "Sentinel bầu master mới, dữ liệu còn nguyên, dashboard không lỗi.",
        "duration": "khoảng 1 phút",
        "steps": [
            ("seed", "Ghi dữ liệu mẫu"),
            ("kill", "Tắt master"),
            ("failover", "Sentinel bầu master mới"),
            ("verify", "Kiểm tra dữ liệu và ghi tiếp"),
            ("recover", "Node cũ trở lại"),
        ],
    },
    {
        "id": "spark_driver",
        "group": "fault",
        "title": "Spark driver chết giữa chừng",
        "summary": "Tắt driver của luồng chính, gửi một giao dịch thử đúng lúc nó đang tắt.",
        "expect": "Driver tự chạy lại từ checkpoint, giao dịch được xử lý đúng một lần.",
        "duration": "khoảng 4 phút",
        "steps": [
            ("baseline", "Ghi lại số liệu trước khi tắt"),
            ("kill", "Tắt Spark driver"),
            ("send", "Gửi giao dịch thử khi driver đang tắt"),
            ("recover", "Driver chạy lại từ checkpoint"),
            ("verify", "Kiểm tra xử lý đúng một lần"),
        ],
    },
    {
        "id": "hive_metastore",
        "group": "fault",
        "title": "Mất 1/2 Hive Metastore",
        "summary": "Tắt 1 bản và kiểm tra kết nối mỗi giây.",
        "expect": "Gần như không gián đoạn, đủ lại 2 bản.",
        "duration": "khoảng 1 phút",
        "steps": [
            ("check", "Kiểm tra 2 bản đang chạy"),
            ("kill", "Tắt 1 bản"),
            ("probe", "Kiểm tra kết nối mỗi giây"),
            ("recover", "Đủ lại 2 bản"),
        ],
    },
    {
        "id": "scale_poller",
        "group": "scale",
        "title": "Dữ liệu dồn ứ, poller tự tăng",
        "summary": "Làm nguồn chậm và lùi vị trí đọc để dữ liệu dồn lại.",
        "expect": "KEDA tăng poller từ 2 lên 6 pod, dữ liệu dồn được xử lý hết.",
        "duration": "khoảng 6 phút",
        "steps": [
            ("overload", "Làm nguồn chậm và dồn dữ liệu"),
            ("scale_up", "KEDA tăng lên 6 pod"),
            ("drain", "Bỏ giới hạn, xử lý hết dữ liệu dồn"),
        ],
    },
    {
        "id": "scale_spark",
        "group": "scale",
        "title": "Giao dịch đổ về dồn dập, Spark tự tăng",
        "summary": "Bơm 600.000 giao dịch giả (nhãn synthetic, không tính vào số liệu) vào Kafka.",
        "expect": (
            "Spark tăng thêm executor, xử lý hết phần dồn; giao dịch giả không vào silver/gold."
        ),
        "duration": "khoảng 3,5 phút (đo trên EKS 22/12)",
        "steps": [
            ("load", "Bơm giao dịch giả vào Kafka"),
            ("scale_up", "Spark tăng executor"),
            ("drain", "Xử lý hết dữ liệu dồn"),
            ("reset", "Trả Spark về 1 executor (khởi động lại driver)"),
        ],
    },
    {
        "id": "scale_api",
        "group": "scale",
        "title": "Nhiều người xem, API tự tăng",
        "summary": "Gửi yêu cầu liên tục vào API của dashboard.",
        "expect": "API tăng từ 3 lên 6 pod, không có yêu cầu nào lỗi.",
        "duration": "khoảng 1 phút",
        "steps": [
            ("load", "Bắt đầu gửi yêu cầu"),
            ("scale_up", "API tăng lên 6 pod"),
            ("summary", "Dừng tải và tổng kết"),
        ],
    },
]

SCENARIO_BY_ID = {s["id"]: s for s in SCENARIOS}
SCENARIO_PUBLIC = [{k: v for k, v in s.items() if k != "steps"} for s in SCENARIOS]
SERIES_NAMES = {"scale_poller": "Lag", "scale_spark": "Còn phải xử lý", "scale_api": "Yêu cầu/giây"}
