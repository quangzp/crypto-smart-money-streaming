"""Silver — luồng Batching: bronze v2 Delta → Structured Streaming → silver Delta.

Checkpoint (local FS hoặc MinIO ``s3a://``) + foreachBatch idempotent (AD2). Silver suy ra
từ bronze (AD9): dựng lại = xóa checkpoint + silver rồi chạy lại.
"""

from smbatch.silver.job import load_prices, run_stream_job
from smbatch.silver.sink import make_batch_writer, write_batch
from smbatch.silver.source import (
    DELTA_FORMAT,
    SYNTHETIC_FORMAT,
    StreamSourceConfig,
    build_source,
)

__all__ = [
    "DELTA_FORMAT",
    "SYNTHETIC_FORMAT",
    "StreamSourceConfig",
    "build_source",
    "load_prices",
    "make_batch_writer",
    "run_stream_job",
    "write_batch",
]
