"""Các hàm dùng chung cho kịch bản ``smplatform.lab``."""

from __future__ import annotations

import datetime as dt
import json
import logging
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from smplatform.core.transfer import parse_transfer
from smplatform.infra.config import load_registry
from smplatform.lab.clients import Clients, is_ready, is_spark_driver, summarize_components
from smplatform.lab.runner import RunContext, ScenarioOutcome, StepHandle

log = logging.getLogger("lab.helpers")

DRILL_TOPIC = "infra.drill.v1"
REPLAY_METRICS = ("exchange_inflow", "exchange_outflow", "fund_to_exchange")


def parse_iso_ts(raw: str | None) -> float | None:
    if not raw:
        return None
    try:
        return dt.datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def fmt(value: float) -> str:
    return f"{value:,.0f}".replace(",", ".")


def retry(sleep: Callable[[float], None], fn: Callable[[], Any], tries: int = 5) -> Any:
    """Lỗi mạng thoáng qua (nhất là lúc pod vừa chết) không được làm hỏng cả lượt chạy."""
    for left in range(tries - 1, -1, -1):
        try:
            return fn()
        except Exception:
            if left == 0:
                raise
            log.warning("Lỗi tạm thời, thử lại", exc_info=True)
            sleep(2.0)


def total(ctx: RunContext, clients: Clients, topic: str) -> int:
    return sum(retry(ctx.sleep, lambda: clients.kafka.end_offsets(topic)).values())


def prom(ctx: RunContext, clients: Clients, query: str) -> float | None:
    return retry(ctx.sleep, lambda: clients.prom.query_scalar(query))


def ready_by_label(pods: list[dict[str, Any]], app_name: str) -> list[dict[str, Any]]:
    return [
        p
        for p in pods
        if (p.get("metadata", {}).get("labels") or {}).get("app.kubernetes.io/name") == app_name
        and is_ready(p)
    ]


def poller_ready_count(clients: Clients) -> int:
    return len(ready_by_label(clients.k8s.list_pods(), "poller"))


def poller_lag(ctx: RunContext, clients: Clients) -> float | None:
    return prom(ctx, clients, f'max(poller_lag_blocks{{namespace="{clients.namespace}"}})')


def pod_uid(pod: dict[str, Any] | None) -> str:
    return "" if pod is None else str((pod.get("metadata") or {}).get("uid") or "")


def ready_elapsed(pods: list[dict[str, Any]], killed_at: float, fallback: float) -> float:
    """Giây từ lúc tắt tới lúc pod thay thế Ready, theo mốc Kubernetes ghi lại."""
    marks = [
        parse_iso_ts(c.get("lastTransitionTime"))
        for p in pods
        for c in ((p.get("status") or {}).get("conditions") or [])
        if c.get("type") == "Ready" and c.get("status") == "True"
    ]
    after = [t for t in marks if t is not None and t >= killed_at]
    return round(max(after) - killed_at, 1) if after else fallback


def system_ready(
    pods: list[dict[str, Any]] | None,
    replaced: dict[str, str] | None = None,
) -> bool:
    if pods is None:
        return False
    if not all(c["status"] == "ok" for c in summarize_components(pods)):
        return False
    if not any(is_spark_driver(p) and is_ready(p) for p in pods):
        return False
    if replaced:
        by_name = {str((p.get("metadata") or {}).get("name") or ""): p for p in pods}
        for name, old_uid in replaced.items():
            pod = by_name.get(name)
            if pod is None or pod_uid(pod) == old_uid or not is_ready(pod):
                return False
    return True


def wait_system_ok(
    ctx: RunContext,
    clients: Clients,
    timeout: float,
    sleep: Callable[[float], None],
    replaced: dict[str, str] | None = None,
) -> bool:
    deadline = ctx.mono() + timeout
    while True:
        pods = retry(sleep, clients.k8s.list_pods)
        if system_ready(pods, replaced):
            return True
        if ctx.mono() >= deadline:
            return False
        sleep(2.0)


def ensure_system_ok(
    ctx: RunContext,
    clients: Clients,
    timeout: float,
    sleep: Callable[[float], None],
    replaced: dict[str, str] | None = None,
) -> None:
    if not wait_system_ok(ctx, clients, timeout, sleep, replaced=replaced):
        raise TimeoutError(f"Hệ thống chưa hồi phục đủ sau {int(timeout)} giây")


def produce_drill_batch(
    ctx: RunContext,
    clients: Clients,
    topic: str,
    count: int,
    *,
    step_id: str | None = None,
    on_item: Callable[[int], None] | None = None,
) -> set[str]:
    acked_ids: set[str] = set()

    def on_delivery(err: Any, msg: Any) -> None:
        if err is None and msg.value() is not None:
            acked_ids.add(msg.value().decode("utf-8", errors="replace"))

    producer = clients.kafka.open_producer()
    for i in range(count):
        ctx.check_stop()
        payload = f"{ctx.run_id}:{i}".encode()
        key = str(i).encode()
        while True:
            try:
                producer.produce(topic, key=key, value=payload, on_delivery=on_delivery)
                break
            except BufferError:
                ctx.check_stop()
                producer.poll(0.1)
        if (i + 1) % 100 == 0:
            producer.poll(0)
            if step_id is not None:
                ctx.set_step_detail(step_id, f"{fmt(i + 1)} / {fmt(count)}")
            ctx.sleep(0.1)
        if on_item is not None:
            on_item(i + 1)

    deadline = ctx.mono() + 120.0
    while producer.flush(1.0) > 0 and ctx.mono() < deadline:
        ctx.check_stop()
    return acked_ids


def read_drill_ids(
    ctx: RunContext,
    clients: Clients,
    topic: str,
    start_offsets: dict[int, int],
    prefix: str,
) -> list[str]:
    end_offsets = clients.kafka.end_offsets(topic)
    to_read = {pid: off for pid, off in start_offsets.items() if end_offsets.get(pid, off) > off}
    read_list: list[str] = []
    if not to_read:
        return read_list

    consumer = clients.kafka.open_consumer(topic, to_read)
    try:
        done: set[int] = set()
        deadline = ctx.mono() + 60.0
        while len(done) < len(to_read) and ctx.mono() < deadline:
            ctx.check_stop()
            t0 = ctx.mono()
            msg = consumer.poll(1.0)
            if msg is None:
                if ctx.mono() - t0 < 0.5:
                    ctx.sleep(1.0)
                continue
            if msg.error():
                continue
            pid = msg.partition()
            if msg.offset() < end_offsets[pid]:
                val = (msg.value() or b"").decode("utf-8", errors="replace")
                if val.startswith(prefix):
                    read_list.append(val)
            if msg.offset() + 1 >= end_offsets[pid]:
                done.add(pid)
    finally:
        consumer.close()
    return read_list


def build_whale_tx(ctx: RunContext, clients: Clients) -> tuple[str, Any, str]:
    reg = load_registry()
    from_addrs, to_addrs = reg.addresses_of("Wintermute"), reg.addresses_of("Binance")
    if not from_addrs or not to_addrs:
        raise RuntimeError("Thiếu địa chỉ Wintermute hoặc Binance trong registry")
    price_usd = clients.metrics_api.overview().get("price_usd")
    if price_usd is None:
        raise RuntimeError("Metrics API không có price_usd")
    as_of = clients.metrics_api.health().get("as_of")
    now_s = int(ctx.now())
    # Không đặt block_time > min(as_of, now) để tránh đẩy watermark Spark làm dữ liệu thật trễ.
    block_time = min(int(as_of), now_s) if as_of is not None else now_s
    tx_hash = "0x" + secrets.token_hex(32)
    amount_eth = 5000
    payload = {
        "schema_version": "v1",
        "tx_hash": tx_hash,
        "log_index": 0,
        "block_number": max(0, block_time // 12),
        "block_time": block_time,
        "from_address": from_addrs[0],
        "to_address": to_addrs[0],
        "token_symbol": "ETH",
        "token_address": None,
        "amount": str(amount_eth),
        "amount_raw": str(amount_eth * 10**18),
        "price_usd": float(price_usd),
        "value_usd": float(amount_eth) * float(price_usd),
        "source": "lab",
    }
    return from_addrs[0], parse_transfer(json.dumps(payload)), tx_hash


def poll_alerts(
    ctx: RunContext,
    consumer: Any,
    tx_hash: str,
    timeout_s: float,
    *,
    stop_on_first: bool = True,
    spark_only: bool = False,
) -> list[tuple[dict[str, Any], float]]:
    matches: list[tuple[dict[str, Any], float]] = []
    deadline = ctx.mono() + timeout_s
    target = tx_hash.lower()
    while ctx.mono() < deadline:
        ctx.check_stop()
        t0 = ctx.mono()
        msg = consumer.poll(1.0)
        if msg is None:
            if ctx.mono() - t0 < 0.5:
                ctx.sleep(1.0)
            continue
        if msg.error():
            continue
        if spark_only and ("producer", b"alert-consumer") in (msg.headers() or ()):
            continue
        try:
            ev = json.loads((msg.value() or b"").decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            continue
        if str(ev.get("tx_hash") or "").lower() == target:
            matches.append((ev, ctx.mono()))
            if stop_on_first:
                return matches
    return matches


@dataclass
class ReplayBaseline:
    as_of: int
    transfers_before: int
    dlq_before: int
    new_tx_before: float | None
    bronze_before: float | None
    silver_before: float | None
    metrics_before: dict[str, dict[int, float]]


def capture_replay_baseline(
    ctx: RunContext,
    clients: Clients,
    step: StepHandle,
) -> ReplayBaseline | ScenarioOutcome:
    as_of_0 = int(clients.metrics_api.health()["as_of"])
    new_tx_0 = prom(ctx, clients, "sum(pipeline_new_transactions_total)")
    ctx.sleep(20.0)
    as_of_1 = int(clients.metrics_api.health()["as_of"])
    new_tx_1 = prom(ctx, clients, "sum(pipeline_new_transactions_total)")

    if as_of_1 != as_of_0 or (
        new_tx_0 is not None and new_tx_1 is not None and new_tx_1 > new_tx_0
    ):
        step.fail("Nguồn vẫn đang phát dữ liệu mới")
        return ScenarioOutcome(
            passed=False, result="Nguồn vẫn đang phát dữ liệu mới, hãy chạy lại sau"
        )
    if new_tx_0 is not None and (new_tx_1 is None or new_tx_1 < new_tx_0):
        step.fail("Spark driver vừa khởi động lại")
        return ScenarioOutcome(
            passed=False, result="Spark driver vừa khởi động lại, hãy chạy lại sau."
        )

    step.detail = f"as_of={as_of_1}"
    return ReplayBaseline(
        as_of=as_of_1,
        transfers_before=total(ctx, clients, "transfers.v1"),
        dlq_before=total(ctx, clients, "transfers.v1.dlq"),
        new_tx_before=new_tx_1,
        bronze_before=prom(ctx, clients, 'sum(stream_input_rows_total{query="bronze"})'),
        silver_before=prom(ctx, clients, 'sum(stream_input_rows_total{query="silver_gold"})'),
        metrics_before={m: dict(clients.metrics_api.daily_metric(m)) for m in REPLAY_METRICS},
    )


def wait_poller_replay(
    ctx: RunContext,
    clients: Clients,
    transfers_before: int,
    dlq_before: int,
) -> tuple[bool, int, int]:
    start = ctx.mono()
    saw_activity = False
    last_off, last_change = (transfers_before, dlq_before), start
    while ctx.mono() - start < 180.0:
        ctx.sleep(1.0)
        lag = poller_lag(ctx, clients)
        t_off = total(ctx, clients, "transfers.v1")
        d_off = total(ctx, clients, "transfers.v1.dlq")
        if (t_off, d_off) != last_off:
            last_off, last_change = (t_off, d_off), ctx.mono()
        if (lag is not None and lag > 0) or t_off > transfers_before or d_off > dlq_before:
            saw_activity = True
        if saw_activity and lag == 0 and ctx.mono() - last_change >= 15.0:
            return True, t_off - transfers_before, d_off - dlq_before
    return False, 0, 0


def wait_spark_replay(
    ctx: RunContext,
    clients: Clients,
    base: ReplayBaseline,
    resent: int,
    *,
    require_bronze: bool = False,
) -> tuple[bool, int, float | None, str | None]:
    start = ctx.mono()
    bronze_done_mono: float | None = None
    while ctx.mono() - start < 240.0:
        ctx.sleep(2.0)
        bronze_lag = prom(ctx, clients, 'sum(stream_kafka_lag_offsets{query="bronze"})')
        silver_now = prom(ctx, clients, 'sum(stream_input_rows_total{query="silver_gold"})')
        new_tx_now = prom(ctx, clients, "sum(pipeline_new_transactions_total)")
        bronze_now = (
            prom(ctx, clients, 'sum(stream_input_rows_total{query="bronze"})')
            if require_bronze
            else None
        )
        bronze_drop = (
            require_bronze
            and base.bronze_before is not None
            and (bronze_now is None or bronze_now < base.bronze_before)
        )
        silver_drop = base.silver_before is not None and (
            silver_now is None or silver_now < base.silver_before
        )
        tx_drop = base.new_tx_before is not None and (
            new_tx_now is None or new_tx_now < base.new_tx_before
        )
        if bronze_drop or silver_drop or tx_drop:
            return (
                False,
                0,
                None,
                "Spark driver đã khởi động lại khiến bộ đếm Prometheus bị đặt lại.",
            )

        silver_grew = (
            silver_now - base.silver_before
            if silver_now is not None and base.silver_before is not None
            else 0.0
        )
        bronze_grew = (
            bronze_now - base.bronze_before
            if bronze_now is not None and base.bronze_before is not None
            else 0.0
        )
        if require_bronze:
            if (
                bronze_done_mono is None
                and bronze_lag is not None
                and bronze_lag == 0
                and bronze_grew >= resent
            ):
                bronze_done_mono = ctx.mono()
            if bronze_done_mono is not None and silver_grew >= resent:
                return True, int(round(bronze_grew)), bronze_done_mono, None
        elif bronze_lag is not None and bronze_lag == 0 and silver_grew >= resent:
            return True, 0, None, None
    return False, 0, None, None


def compare_daily_metrics(clients: Clients, metrics_before: dict[str, dict[int, float]]) -> int:
    diff_points = 0
    for m in REPLAY_METRICS:
        after_pts = dict(clients.metrics_api.daily_metric(m))
        before_pts = metrics_before[m]
        for ts in set(before_pts) | set(after_pts):
            v0, v1 = before_pts.get(ts), after_pts.get(ts)
            if v0 is None or v1 is None or abs(v1 - v0) > 1e-6:
                diff_points += 1
    return diff_points


def finish_replay_compare(
    ctx: RunContext,
    clients: Clients,
    base: ReplayBaseline,
    step: StepHandle,
) -> tuple[int, int] | ScenarioOutcome:
    step.detail = "Chờ 65s để hết cache Metrics API"
    ctx.sleep(65.0)
    new_tx_after = prom(ctx, clients, "sum(pipeline_new_transactions_total)")
    if base.new_tx_before is not None and (
        new_tx_after is None or new_tx_after < base.new_tx_before
    ):
        step.fail("Spark driver khởi động lại")
        return ScenarioOutcome(
            passed=False,
            result="Spark driver đã khởi động lại trước khi đối chiếu số liệu.",
        )
    new_tx_delta = int(round((new_tx_after or 0.0) - (base.new_tx_before or 0.0)))
    return new_tx_delta, compare_daily_metrics(clients, base.metrics_before)
