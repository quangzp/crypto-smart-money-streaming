"""Label registry v2 (T3.3a, AD10) — bảng tham chiếu của luồng Batching, nuôi cả luồng Real-time.

- ``heuristic`` — suy ra deposit address từ silver (≥ N lần chuyển tiếp vào một sàn trong T giờ).
- ``job``       — gộp nhãn tay + seed + deposit thành ``g_label_registry`` SCD2 theo event-time.
"""
