"""Một writer cho mỗi bảng Delta (``tasks/fault-tolerance-plan.md`` D7).

Delta trên S3/R2 không có rename nguyên tử: Spark (``S3SingleDriverLogStore``) và delta-rs
(``AWS_S3_ALLOW_UNSAFE_RENAME``) chỉ đúng khi **một** tiến trình ghi một bảng tại một thời điểm.
Hai writer cùng ghi version N của ``_delta_log`` ⇒ một commit bị ghi đè im lặng ⇒ mất dữ liệu.

DAG đã có ``max_active_runs=1``, nhưng vẫn còn người chạy tay. Module này cưỡng chế ở mức job:
mỗi job ghi lake giữ **Postgres advisory lock** (cấp session) cho từng bảng nó ghi, suốt thời gian
chạy. Job thứ hai cùng bảng thất bại ngay (``LakeBusy``, mã thoát ``EXIT_LAKE_BUSY``) thay vì ghi
chồng. Tiến trình chết ⇒ kết nối đóng ⇒ Postgres tự nhả khoá: không có khoá treo.

Tắt bằng ``LAKE_WRITER_LOCK=0`` (test, chạy một mình không có Postgres).
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Callable, Iterator
from contextlib import contextmanager

EXIT_LAKE_BUSY = 75  # EX_TEMPFAIL: thử lại sau — Airflow retry là đúng hành vi


class LakeBusy(RuntimeError):
    """Bảng đang có writer khác."""


def lock_key(table_uri: str) -> int:
    """Khoá bigint ổn định cho một bảng: ``s3://`` và ``s3a://`` cùng bảng ra cùng khoá."""
    uri = table_uri.rstrip("/")
    if uri.startswith("s3a://"):
        uri = "s3://" + uri[len("s3a://") :]
    return int.from_bytes(hashlib.sha256(uri.encode()).digest()[:8], "big", signed=True)


def enabled() -> bool:
    return os.environ.get("LAKE_WRITER_LOCK", "1").lower() not in ("0", "false", "no")


@contextmanager
def lake_writer(*table_uris: str, connect: Callable | None = None) -> Iterator[None]:
    """Giữ khoá ghi cho các bảng ``table_uris``; ``LakeBusy`` nếu bảng nào đang bị giữ."""
    if not enabled() or not table_uris:
        yield
        return
    if connect is None:
        from smbatch.postgres import connect
    conn = connect()
    conn.autocommit = True
    held: list[int] = []
    try:
        # theo thứ tự khoá ⇒ hai job xin cùng tập bảng không chờ vòng nhau
        for key, uri in sorted({lock_key(u): u for u in table_uris}.items()):
            row = conn.execute("SELECT pg_try_advisory_lock(%s) AS ok", (key,)).fetchone()
            ok = row["ok"] if isinstance(row, dict) else row[0]
            if not ok:
                raise LakeBusy(f"bảng {uri} đang có writer khác (advisory lock {key})")
            held.append(key)
        yield
    finally:
        for key in held:
            conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
        conn.close()


def run_exclusive(table_uris: list[str], job: Callable[[], int]) -> int:
    """Chạy ``job`` trong khi giữ khoá ghi; bảng bận ⇒ in lý do, trả ``EXIT_LAKE_BUSY``."""
    try:
        with lake_writer(*table_uris):
            return job()
    except LakeBusy as exc:
        print(f"[lake-lock] {exc}", flush=True)
        return EXIT_LAKE_BUSY
