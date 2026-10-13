"""Stream layer (T2.3): Kafka ``transfers.v1`` → Structured Streaming → silver Delta.

Skeleton: checkpoint (local FS hoặc MinIO ``s3a://``) + foreachBatch idempotent
(AD2). Nghiệp vụ alert/netflow dựng trên nền này ở T3.1/T3.2.
"""

from smplatform.stream.job import build_spark_session, run_stream_job
from smplatform.stream.silver import make_batch_writer, write_batch
from smplatform.stream.source import (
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
    "build_spark_session",
    "make_batch_writer",
    "run_stream_job",
    "write_batch",
]
