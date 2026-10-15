"""Silver (T2.3) — đường batch: nguồn → Structured Streaming → silver Delta.

Checkpoint (local FS hoặc MinIO ``s3a://``) + foreachBatch idempotent (AD2).
Nguồn hiện tại là Kafka ``transfers.v1``; T3.0b đổi sang bronze (AD9).
"""

from smplatform.batch.silver.job import run_stream_job
from smplatform.batch.silver.sink import make_batch_writer, write_batch
from smplatform.batch.silver.source import (
    KAFKA_FORMAT,
    SYNTHETIC_FORMAT,
    StreamSourceConfig,
    build_source,
)

__all__ = [
    "KAFKA_FORMAT",
    "SYNTHETIC_FORMAT",
    "StreamSourceConfig",
    "build_source",
    "make_batch_writer",
    "run_stream_job",
    "write_batch",
]
