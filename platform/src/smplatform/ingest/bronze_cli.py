"""CLI nạp sample synthetic vào bronze (T1.6).

Chạy:
    python -m smplatform.ingest.bronze_cli \
        --input platform/tests/fixtures/transfer_v1/valid \
        --uri s3://bronze/transfers

``--uri`` nhận ``s3://bucket/path`` (cần ``MINIO_ENDPOINT``) hoặc đường dẫn local.
Env MinIO: ``MINIO_ENDPOINT`` · ``MINIO_ROOT_USER`` · ``MINIO_ROOT_PASSWORD`` ·
``MINIO_ALLOW_HTTP`` (mặc định true cho kind/NodePort dev).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from smplatform.contracts.transfer import InvalidTransferError
from smplatform.ingest.bronze import (
    parse_records,
    read_bronze,
    storage_options_from_env,
    write_bronze,
)


def load_raws(path: Path) -> list[str]:
    """Đọc file .json (1 object), mảng JSON, .jsonl hoặc thư mục các file .json."""
    if path.is_dir():
        return [file.read_text(encoding="utf-8") for file in sorted(path.glob("*.json"))]
    text = path.read_text(encoding="utf-8")
    try:
        doc = json.loads(text)
    except json.JSONDecodeError:
        return [line for line in text.splitlines() if line.strip()]
    if isinstance(doc, list):
        return [json.dumps(item) for item in doc]
    return [text]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True, help="file .json/.jsonl hoặc thư mục")
    parser.add_argument(
        "--uri", required=True, help="vd s3://bronze/transfers hoặc đường dẫn local"
    )
    parser.add_argument("--mode", choices=("append", "overwrite"), default="append")
    args = parser.parse_args(argv)

    try:
        rows = parse_records(load_raws(args.input))
    except InvalidTransferError as exc:
        print(f"bronze: từ chối input — {exc}", file=sys.stderr)
        return 1

    options = storage_options_from_env()
    written = write_bronze(rows, args.uri, storage_options=options, mode=args.mode)
    total = read_bronze(args.uri, storage_options=options)
    dates = sorted({row["date"] for row in total})
    print(f"bronze: +{written} rows -> {args.uri}; tổng {len(total)} rows, partitions date={dates}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
