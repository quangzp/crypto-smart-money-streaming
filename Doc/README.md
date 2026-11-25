# Doc — Smart Money Platform (CryptoQuant-lite cho ETH)

Bộ tài liệu tóm tắt phần đã thực hiện 05–13/10/2026 (nhánh `dev_manh`): hạ tầng K8s, GCP, diễn tập lỗi và hệ thống phân tích ETH.

| File | Nội dung |
|---|---|
| [APP.md](APP.md) | **Hệ thống ETH kiểu CryptoQuant**: luồng dữ liệu, chỉ số, mã nguồn, cách chạy demo, kết quả kiểm chứng |
| [IMPLEMENTATION.md](IMPLEMENTATION.md) | Những gì đã làm: quyết định, file đã tạo, đã kiểm chứng gì, sự cố + cách xử lý, việc còn lại |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Kiến trúc Lambda, topology K8s multi-node, luồng dữ liệu, HA/chịu lỗi, môi trường |
| [SKILLS.md](SKILLS.md) | Kỹ năng/công nghệ thể hiện, đối chiếu yêu cầu môn học (≤ 27 dòng) |
| [GCP.md](GCP.md) | Triển khai prod trên Google Cloud ($300): thiết kế theo ngân sách, việc bạn tự làm, các bước, dọn dẹp |
| [R2.md](R2.md) | Lưu dữ liệu batch trên Cloudflare R2: bucket, lấy key, cấu hình `.env.r2`, chạy job, xử lý lỗi |
| [SCALING.md](SCALING.md) | Tự động scale (HPA, KEDA, Cluster Autoscaler) và scale tay: thêm node trên kind/GKE, scale từng hệ dữ liệu sau khi có node, bớt node, poller tự chia shard |
| [drills/README.md](drills/README.md) | 11 kịch bản thử lỗi (Kafka, MinIO, Cassandra, Redis, mất node, Spark exactly-once, khôi phục lakehouse) |

Tài liệu thiết kế gốc của nhóm vẫn ở [`docs/design/`](../docs/design/) và [`BUSINESS.md`](../BUSINESS.md).
