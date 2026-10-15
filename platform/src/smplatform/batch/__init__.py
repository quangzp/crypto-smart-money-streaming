"""Đường batch / chính xác (AD9): bronze → silver → gold ``final``.

- ``batch.silver`` — làm sạch + dedup → silver Delta (T2.3, nguồn đổi sang bronze ở T3.0b).
- ``batch.gold``   — silver → gold (alerts + netflow) + GE validation (T2.4).

Logic rule dùng chung với đường real-time nằm ở ``smplatform.rules``.
"""
