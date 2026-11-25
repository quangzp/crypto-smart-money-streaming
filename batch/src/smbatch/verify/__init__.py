"""Kiểm bất biến dữ liệu (chịu lỗi dữ liệu, GĐ1 — ``tasks/fault-tolerance-plan.md`` §1).

- I1 đầy đủ: dải block liền mạch; nguồn = bronze; mọi dòng bronze có mặt ở silver hoặc quarantine.
- I2 duy nhất: không trùng khóa ở silver / gold.
- I3 tất định: dấu vân tay (fingerprint) gold theo partition để so hai lần chạy.
- I4 không hạ cấp: bản ``final``/``retracted`` của gold không bị kho phục vụ giữ ở ``provisional``.
- I5 hội tụ: không còn ``provisional`` nào trong khoảng dữ liệu đã chốt.

Logic thuần ở ``invariants`` (test không cần Spark/Postgres), đọc dữ liệu ở ``sources``,
CLI: ``python -m smbatch.verify``.
"""
