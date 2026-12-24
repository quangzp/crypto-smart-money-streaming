"""Bộ sinh giao dịch giả (nhãn synthetic) cho kịch bản ``scale_spark``."""

from __future__ import annotations

import json
import logging
import random
import time
from collections.abc import Callable
from typing import Any

from smplatform.core.transfer import TOKEN_CONTRACTS
from smplatform.lab.clients import is_terminating

log = logging.getLogger("lab.loadgen")

SYNTHETIC_SOURCE = "synthetic"
# 600.000 thì 1 executor tự nuốt hết; mức này mới xếp hàng quá schedulerBacklogTimeout (120 giây)
LOAD_RECORDS = 2_400_000
USDT_CONTRACT = TOKEN_CONTRACTS["USDT"]
STREAM_APP = "smart-money-stream"
MAX_STREAM_EXECUTORS = 4


def stream_executors(pods: list[dict[str, Any]]) -> int:
    count = 0
    for pod in pods:
        if is_terminating(pod):
            continue
        labels = (pod.get("metadata") or {}).get("labels") or {}
        if (
            labels.get("spark-role") == "executor"
            and labels.get("sparkoperator.k8s.io/app-name") == STREAM_APP
            and (pod.get("status") or {}).get("phase") == "Running"
        ):
            count += 1
    return count


def build_synthetic_payload(rng: random.Random, as_of: int) -> dict[str, Any]:
    block_time = as_of - rng.randint(0, 600)
    amount = rng.randint(100, 50_000)
    return {
        "schema_version": "v1",
        "tx_hash": f"0x{rng.getrandbits(256):064x}",
        "log_index": 0,
        "block_number": block_time // 12,
        "block_time": block_time,
        "from_address": f"0x{rng.getrandbits(160):040x}",
        "to_address": f"0x{rng.getrandbits(160):040x}",
        "token_symbol": "USDT",
        "token_address": USDT_CONTRACT,
        "amount": str(amount),
        "amount_raw": str(amount * 10**6),
        "price_usd": 1.0,
        "value_usd": float(amount),
        "source": SYNTHETIC_SOURCE,
    }


def produce_synthetic(
    producer: Any,
    topic: str,
    total: int,
    as_of: int,
    *,
    rng: random.Random,
    check_stop: Callable[[], None],
    on_progress: Callable[[int], None] | None = None,
) -> int:
    acked = 0
    failed = 0

    def on_delivery(err: Any, _msg: Any) -> None:
        nonlocal acked, failed
        if err is None:
            acked += 1
        else:
            failed += 1

    check_stop()
    for i in range(total):
        payload = build_synthetic_payload(rng, as_of)
        key = payload["tx_hash"].encode()
        value = json.dumps(payload, separators=(",", ":")).encode()
        while True:
            try:
                producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:
                check_stop()
                producer.poll(0.5)
        sent = i + 1
        if sent % 1_000 == 0:
            producer.poll(0)
        if sent % 10_000 == 0:
            check_stop()
            if on_progress is not None:
                on_progress(sent)

    deadline = time.monotonic() + 120.0
    while time.monotonic() < deadline:
        remaining = producer.flush(1.0)
        if remaining == 0:
            break
        check_stop()
    if failed:
        log.warning("Gửi %s có %d bản ghi lỗi delivery", topic, failed)
    return acked
