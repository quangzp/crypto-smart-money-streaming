# Spark streaming: 1 executor so với 4 executor (AWS EKS, 22/12/2026)

Thử nghiệm: bơm 600.000 giao dịch giả (`source=synthetic`) vào Kafka `transfers.v1`, rồi đo thời gian query `bronze` xử lý hết.
Cả hai lần chạy trên cùng cluster, cùng cấu hình:
- máy m7i-flex.large;
- mỗi executor 1 core;
- trigger 15 giây;
- `MAX_OFFSETS_PER_TRIGGER = 500000`.

Chỉ thay đổi `maxExecutors`. Mỗi lần đổi, Spark driver khởi động lại.

## Kết quả

| | 1 executor | 4 executor |
|---|---|---|
| Số lô bronze để xử lý 600.000 dòng | 2 | 2 |
| Thời gian trung bình mỗi lô | 41,3 s | **26,7 s** (nhanh hơn khoảng 1,5 lần) |
| Thời gian từ lúc bắt đầu bơm đến lúc xử lý xong | 107 s | **71 s** |
| Tốc độ tính trên cả quá trình | khoảng 5.600 giao dịch/giây | **khoảng 8.500 giao dịch/giây** |
| Thời gian bơm 600.000 giao dịch vào Kafka | 16,6 s | 30,4 s |

## Cách đọc cho đúng

- **Giới hạn đọc mỗi lô quyết định có thấy được tác dụng của nhiều executor hay không.**
  - Với giới hạn cũ 100.000 dòng mỗi lô, tốc độ gần như cố định ở khoảng 100.000 dòng mỗi 20 giây, dù có 1 hay 4 executor.
  - Ví dụ: kịch bản Lab `scale_spark` ngày 22/12 chạy từ 1 lên 4 executor mất 137 s, chạy từ 3 lên 4 executor mất khoảng 100 s.
  - Giới hạn đã được nâng lên 500.000 dòng mỗi lô. Giờ mỗi lô lớn hơn, và có nhiều executor thì lô chạy xong nhanh hơn.
- **Tăng 4 lần số executor nhưng chỉ nhanh hơn khoảng 1,5 lần**, vì mỗi lô còn những phần không chia cho nhiều executor được:
  - ghi Delta lên MinIO;
  - commit offset;
  - driver lên kế hoạch cho lô.

  Mẫu đo nhỏ (2 lô mỗi lần chạy) nên chỉ dùng để thấy xu hướng.
- Ở lần chạy 4 executor, cả 4 executor đã có sẵn từ đầu: sau khi khởi động lại, driver phải đọc nốt phần dữ liệu tồn nên tự tăng lên 4. Vì vậy lần đo này không tính thời gian chờ executor mới khởi động. Thời gian scale riêng được đo trong kịch bản Lab `scale_spark`: từ 1 lên 2 executor sau khoảng 10 s, lên 4 executor sau khoảng 40 s.
- Bơm dữ liệu ở lần 4 executor chậm hơn (30 s so với 17 s), có lẽ vì pod lab nằm chung máy với executor. Khác biệt này không ảnh hưởng thời gian mỗi lô.
- Giao dịch giả đi qua bronze và netflow nhưng bị lọc trước silver/gold. `pipeline_new_transactions_total` không tăng.

Script đo chạy trong pod `lab`. Nó đọc `stream_input_rows_total`, `stream_batches_total` và `stream_batch_duration_seconds{query="bronze"}` từ Prometheus, mỗi 5 giây một lần.
