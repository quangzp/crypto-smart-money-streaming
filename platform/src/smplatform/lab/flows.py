"""Bốn kịch bản luồng dữ liệu, batch Airflow và mở rộng Metrics API."""

from __future__ import annotations

import math
import random
import threading
import time
from collections.abc import Callable, Sequence
from typing import Any

import httpx

from smplatform.lab import loadgen
from smplatform.lab.clients import Clients, is_ready, is_spark_driver
from smplatform.lab.helpers import (
    capture_replay_baseline,
    finish_replay_compare,
    fmt,
    parse_iso_ts,
    pod_uid,
    prom,
    ready_by_label,
    retry,
    wait_poller_replay,
    wait_spark_replay,
)
from smplatform.lab.loadgen import stream_executors
from smplatform.lab.runner import RunContext, ScenarioOutcome

DAILY_TASKS = ("gold_wallets", "analytics")
BATCH_TASKS = (
    "prices",
    "ingest",
    "bronze",
    "silver",
    "gate",
    "gold",
    "publish",
    "finalize",
    "verify",
)
RUNNING_STATES = frozenset(
    {"running", "queued", "scheduled", "up_for_retry", "deferred", "restarting"}
)
FAILED_STATES = frozenset({"failed", "upstream_failed"})
API_LOAD_PATHS = (
    "/api/v1/assets/eth/overview",
    "/api/v1/alerts?limit=50",
    "/api/v1/assets/eth/metrics/exchange_inflow?interval=1d&range=30d",
)
# Spark vừa khởi động lại chưa chạy lô nào thì chưa có chuỗi số đếm: coi là 0
BRONZE_ROWS_QUERY = 'sum(stream_input_rows_total{query="bronze"}) or vector(0)'
# silver_gold lọc giao dịch giả ngay ở nguồn đọc nên số dòng đọc là 0: đếm số lô
SILVER_BATCHES_QUERY = 'sum(stream_batches_total{query="silver_gold"}) or vector(0)'
STREAM_DRIVER = "smart-money-stream-driver"
NEW_TX_QUERY = "sum(pipeline_new_transactions_total)"
_RESTART_MSG = "Spark driver khởi động lại giữa chừng (bộ đếm bị reset), không đo được"


def run_replay_day(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    with ctx.step("baseline") as s:
        base_or_fail = capture_replay_baseline(ctx, clients, s)
        if isinstance(base_or_fail, ScenarioOutcome):
            return base_or_fail
        base = base_or_fail

    with ctx.step("rewind") as s:
        t_rewind = ctx.mono()
        rewound = clients.redis.rewind_cursors(7200)
        if rewound == 0:
            raise RuntimeError("Không tìm thấy cursor của poller trong Redis")
        s.detail = f"Đã lùi {fmt(rewound)} ví 7.200 block"

    with ctx.step("poller") as s:
        done, resent, _dlq_delta = wait_poller_replay(
            ctx, clients, base.transfers_before, base.dlq_before
        )
        if not done:
            s.fail("Quá 180 giây poller chưa xử lý xong")
            return ScenarioOutcome(
                passed=False,
                result="Poller chưa đọc lại xong dữ liệu trong 180 giây.",
            )
        s.detail = f"{fmt(resent)} bản ghi vào Kafka"

    with ctx.step("spark") as s:
        done, bronze_delta, bronze_done_mono, err = wait_spark_replay(
            ctx, clients, base, resent, require_bronze=True
        )
        if not done:
            msg = err or "Spark chưa xử lý hết dữ liệu phát lại trong 240 giây."
            s.fail(err or "Quá 240 giây Spark chưa xử lý hết")
            return ScenarioOutcome(passed=False, result=msg)
        s.detail = f"Bronze +{fmt(bronze_delta)} · lag = 0"

    with ctx.step("compare") as s:
        res = finish_replay_compare(ctx, clients, base, s)
        if isinstance(res, ScenarioOutcome):
            return res
        new_tx_delta, diff_points = res
        elapsed_s = max(0.1, (bronze_done_mono or ctx.mono()) - t_rewind)
        rate = resent / elapsed_s

        ctx.set_fact("Số ví", fmt(rewound))
        ctx.set_fact("Bản ghi vào Kafka", fmt(resent))
        ctx.set_fact("Bản ghi Spark đọc", fmt(bronze_delta))
        ctx.set_fact("Giao dịch mới", fmt(new_tx_delta))
        ctx.set_fact("Điểm số liệu bị lệch", fmt(diff_points))
        ctx.set_fact("Tốc độ", f"{fmt(rate)} bản ghi/giây")

        passed = resent > 0 and bronze_delta == resent and new_tx_delta == 0 and diff_points == 0
        if not passed:
            reasons = []
            if resent <= 0:
                reasons.append("không có bản ghi vào Kafka")
            if bronze_delta != resent:
                reasons.append(f"Spark đọc {bronze_delta} != {resent}")
            if new_tx_delta != 0:
                reasons.append(f"thêm {new_tx_delta} giao dịch mới")
            if diff_points != 0:
                reasons.append(f"lệch {diff_points} điểm số liệu")
            msg = "Thất bại: " + ", ".join(reasons) + "."
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)
        s.detail = "Số liệu trùng khớp hoàn toàn"

    return ScenarioOutcome(
        passed=True,
        result=(
            f"Đã phát lại {fmt(resent)} bản ghi qua Kafka và Spark ({fmt(rate)} bản ghi/giây); "
            "không thêm giao dịch trùng và số liệu dashboard không đổi."
        ),
    )


def _fail_extra_runs(clients: Clients, dag_id: str, own_run_id: str) -> None:
    for extra in clients.airflow.active_runs(dag_id):
        extra_id = str(extra["dag_run_id"])
        if extra_id != own_run_id:
            clients.airflow.set_dag_run_state(dag_id, extra_id, "failed")


def run_dag(
    ctx: RunContext,
    clients: Clients,
    dag_id: str,
    tasks: Sequence[str],
    timeout: float,
) -> ScenarioOutcome:
    dag_run_id = f"lab-{ctx.run_id}"
    state_ref = {"unpaused": False, "triggered": False, "finished": False}

    with ctx.step("trigger") as s:
        if clients.airflow.active_runs(dag_id):
            s.fail("Job đang chạy từ trước, đợi xong rồi thử lại")
            return ScenarioOutcome(
                passed=False,
                result="Job đang chạy từ trước, đợi xong rồi thử lại",
            )
        was_paused = bool(clients.airflow.get_dag(dag_id).get("is_paused"))

        def cleanup() -> None:
            # Đóng lịch trước: hủy lượt chạy khi lịch còn mở thì Airflow có thể tạo ngay lượt mới.
            try:
                if state_ref["unpaused"]:
                    retry(ctx.cleanup_sleep, lambda: clients.airflow.set_paused(dag_id, True))
            finally:
                if state_ref["triggered"] and not state_ref["finished"]:
                    retry(
                        ctx.cleanup_sleep,
                        lambda: clients.airflow.set_dag_run_state(dag_id, dag_run_id, "failed"),
                    )
            if state_ref["unpaused"]:
                # Lượt theo lịch tạo ra trong lúc lịch còn mở; lúc bắt đầu chưa có lượt nào.
                retry(ctx.cleanup_sleep, lambda: _fail_extra_runs(clients, dag_id, dag_run_id))

        ctx.on_cleanup(cleanup)
        clients.airflow.trigger_dag(dag_id, dag_run_id)
        state_ref["triggered"] = True
        if was_paused:
            state_ref["unpaused"] = True
            clients.airflow.set_paused(dag_id, False)
            # Mở lịch thì Airflow tạo ngay lượt theo lịch và cho nó chạy trước lượt của Lab
            # (max_active_runs=1, EKS 22/12): hủy ngay, không đợi tới lúc dọn dẹp.
            _fail_extra_runs(clients, dag_id, dag_run_id)
        s.detail = f"{dag_id} · {dag_run_id}"

    start_mono = ctx.mono()
    deadline = start_mono + timeout
    run_state = ""
    ti_by_id: dict[str, dict[str, Any]] = {}
    while True:
        ctx.sleep(5.0)
        if state_ref["unpaused"]:
            retry(ctx.sleep, lambda: _fail_extra_runs(clients, dag_id, dag_run_id))
        run_info = retry(ctx.sleep, lambda: clients.airflow.get_dag_run(dag_id, dag_run_id))
        tis = retry(ctx.sleep, lambda: clients.airflow.get_task_instances(dag_id, dag_run_id))
        ti_by_id = {str(ti.get("task_id") or ""): ti for ti in tis}

        for tid in tasks:
            ti = ti_by_id.get(tid)
            if ti is None:
                continue
            st = str(ti.get("state") or "")
            try_num = ti.get("try_number")
            started = parse_iso_ts(ti.get("start_date"))
            ended = parse_iso_ts(ti.get("end_date"))
            if st == "success":
                detail = f"lần thử {try_num}" if try_num else "xong"
                ctx.set_step(
                    tid, "done", started_at=started, finished_at=ended or ctx.now(), detail=detail
                )
            elif st in RUNNING_STATES:
                detail = f"{st} · lần thử {try_num}" if try_num is not None else st
                ctx.set_step(tid, "running", started_at=started, detail=detail)
            elif st in FAILED_STATES:
                detail = f"{st} · lần thử {try_num}" if try_num is not None else st
                ctx.set_step(
                    tid,
                    "failed",
                    started_at=started,
                    finished_at=ended or ctx.now(),
                    detail=detail,
                )

        run_state = str(run_info.get("state") or "")
        if run_state in ("success", "failed"):
            state_ref["finished"] = True
            break
        if ctx.mono() >= deadline:
            break

    if not state_ref["finished"]:
        for tid in tasks:
            if str((ti_by_id.get(tid) or {}).get("state") or "") in RUNNING_STATES:
                ctx.set_step(tid, "failed", finished_at=ctx.now(), detail="Quá thời gian")

    elapsed_s = round(max(0.0, ctx.mono() - start_mono), 1)
    done_tasks = sum(1 for tid in tasks if (ti_by_id.get(tid) or {}).get("state") == "success")
    ctx.set_fact("Mã lần chạy", dag_run_id)
    ctx.set_fact("Thời gian chạy", f"{elapsed_s:.1f}s")
    ctx.set_fact("Số bước xong", f"{done_tasks}/{len(tasks)}")

    if run_state != "success":
        if run_state == "failed":
            return ScenarioOutcome(
                passed=False,
                result=f"Job {dag_id} ({dag_run_id}) thất bại ({done_tasks}/{len(tasks)} bước).",
            )
        return ScenarioOutcome(
            passed=False,
            result=f"Quá {int(timeout)} giây job {dag_id} ({dag_run_id}) chưa chạy xong.",
        )

    if dag_id == "smart_money_batch":
        ctx.set_step_detail("verify", "Chờ 65s để hết cache Metrics API")
        ctx.sleep(65.0)
        alerts_body = retry(ctx.sleep, lambda: clients.metrics_api.alerts(200))
        items = list(alerts_body.get("items") or [])
        final_count = sum(1 for a in items if a.get("signal_state") == "final")
        ctx.set_fact("Cảnh báo đã chốt", fmt(final_count))
        ctx.set_step_detail("verify", f"Đã chốt {fmt(final_count)}/{fmt(len(items))} cảnh báo")
        return ScenarioOutcome(
            passed=True,
            result=(
                f"Job {dag_id} hoàn thành {len(tasks)}/{len(tasks)} bước sau {elapsed_s:.1f}s; "
                f"có {fmt(final_count)} cảnh báo đã chốt."
            ),
        )

    return ScenarioOutcome(
        passed=True,
        result=f"Job {dag_id} hoàn thành {len(tasks)}/{len(tasks)} bước sau {elapsed_s:.1f}s.",
    )


def run_daily_batch(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    return run_dag(ctx, clients, "smart_money_daily", DAILY_TASKS, 1500.0)


def run_batch_finalize(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    return run_dag(ctx, clients, "smart_money_batch", BATCH_TASKS, 3600.0)


class _ApiLoadRunner:
    def __init__(
        self,
        base_url: str,
        stop_event: threading.Event,
        workers: int = 16,
        request_fn: Callable[[httpx.Client, str], int] | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._stop = stop_event
        self._lock = threading.Lock()
        self._total = 0
        self._errors = 0
        self._latencies: list[float] = []
        self._request_fn = request_fn
        self._threads = [
            threading.Thread(target=self._worker, args=(i,), daemon=True) for i in range(workers)
        ]
        for t in self._threads:
            t.start()

    def _worker(self, worker_id: int) -> None:
        limits = httpx.Limits(max_keepalive_connections=0)
        idx = worker_id
        with httpx.Client(
            base_url=self._base_url,
            timeout=10.0,
            headers={"Connection": "close"},
            limits=limits,
        ) as client:
            while not self._stop.is_set():
                path = API_LOAD_PATHS[idx % len(API_LOAD_PATHS)]
                idx += 1
                t0 = time.monotonic()
                failed = False
                try:
                    status = (
                        self._request_fn(client, path)
                        if self._request_fn is not None
                        else client.get(path).status_code
                    )
                    if status >= 400:
                        failed = True
                except Exception:
                    failed = True
                dt_s = time.monotonic() - t0
                with self._lock:
                    self._total += 1
                    if failed:
                        self._errors += 1
                    self._latencies.append(dt_s)

    def snapshot(self) -> tuple[int, int, list[float]]:
        with self._lock:
            return self._total, self._errors, list(self._latencies)

    def stop(self) -> None:
        self._stop.set()
        # Dài hơn timeout của một yêu cầu, để tổng kết không bỏ sót yêu cầu đang dở
        deadline = time.monotonic() + 12.0
        for t in self._threads:
            t.join(timeout=max(0.0, deadline - time.monotonic()))


def start_api_load(clients: Clients, stop_event: threading.Event) -> _ApiLoadRunner:
    base_url = getattr(clients.metrics_api, "base_url", "http://metrics-api")
    return _ApiLoadRunner(base_url, stop_event)


def _api_ready_count(clients: Clients) -> int:
    return len(ready_by_label(clients.k8s.list_pods(), "metrics-api"))


def _percentile_ms(latencies: list[float], q: float) -> float | None:
    if not latencies:
        return None
    ordered = sorted(latencies)
    idx = min(len(ordered) - 1, max(0, math.ceil(q * len(ordered)) - 1))
    return ordered[idx] * 1000.0


def run_scale_api(
    ctx: RunContext,
    clients: Clients,
    *,
    start_load: Callable[[Clients, threading.Event], Any] | None = None,
) -> ScenarioOutcome:
    stop_load = threading.Event()
    loader: Any = None

    def stop_loader() -> None:
        stop_load.set()
        if loader is not None:
            loader.stop()

    ctx.on_cleanup(stop_loader)

    with ctx.step("load") as s:
        loader = (start_load or start_api_load)(clients, stop_load)
        initial_pods = retry(ctx.sleep, lambda: _api_ready_count(clients))
        ctx.add_sample(0.0, initial_pods)
        s.detail = f"16 luồng · {initial_pods} pod sẵn sàng"

    max_pods = initial_pods
    max_rps = 0.0
    reached_6 = initial_pods >= 6
    with ctx.step("scale_up") as s:
        start_mono = ctx.mono()
        prev_mono = start_mono
        prev_total = 0
        while not reached_6 and ctx.mono() - start_mono < 360.0:
            ctx.sleep(5.0)
            now_mono = ctx.mono()
            ready_pods = retry(ctx.sleep, lambda: _api_ready_count(clients))
            total_now, errors_now, _lats = loader.snapshot()
            dt_s = max(1e-6, now_mono - prev_mono)
            rps = round((total_now - prev_total) / dt_s, 1)
            prev_mono, prev_total = now_mono, total_now

            ctx.add_sample(rps, ready_pods)
            max_pods = max(max_pods, ready_pods)
            max_rps = max(max_rps, rps)
            ctx.set_step_detail(
                "scale_up",
                f"{ready_pods}/6 pod · {fmt(rps)} req/s · lỗi {fmt(errors_now)}",
            )
            if ready_pods >= 6:
                reached_6 = True
                scale_time_s = round(now_mono - start_mono, 1)
                s.detail = f"Đạt 6 pod sau {scale_time_s:.1f}s"
                break

        if not reached_6:
            s.fail(f"Quá 360 giây API chưa tăng đủ 6 pod (cao nhất {max_pods})")

    with ctx.step("summary") as s:
        stop_loader()
        total_reqs, failed_reqs, latencies = loader.snapshot()
        p95_ms = _percentile_ms(latencies, 0.95)
        ctx.set_fact("Số pod cao nhất", str(max_pods))
        ctx.set_fact("Tổng yêu cầu", fmt(total_reqs))
        ctx.set_fact("Yêu cầu lỗi", fmt(failed_reqs))
        ctx.set_fact("Tốc độ cao nhất", f"{fmt(max_rps)} yêu cầu/giây")
        ctx.set_fact("Độ trễ p95", f"{p95_ms:.0f} ms" if p95_ms is not None else "-")

        if not reached_6:
            msg = (
                f"Quá 360 giây Metrics API chưa tăng đủ 6 pod "
                f"(cao nhất {max_pods}, {fmt(failed_reqs)} lỗi)."
            )
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)
        if failed_reqs > 0:
            msg = (
                f"Metrics API đã tăng lên {max_pods} pod nhưng có "
                f"{fmt(failed_reqs)}/{fmt(total_reqs)} yêu cầu lỗi."
            )
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)
        s.detail = f"{fmt(total_reqs)} yêu cầu · 0 lỗi"

    return ScenarioOutcome(
        passed=True,
        result=(
            f"Metrics API đã tăng lên {max_pods} pod (tối đa {fmt(max_rps)} yêu cầu/giây, "
            f"0/{fmt(total_reqs)} lỗi); HPA sẽ tự giảm về 3 pod sau khoảng 5 phút."
        ),
    )


def run_scale_spark(
    ctx: RunContext,
    clients: Clients,
    *,
    produce: Callable[..., int] | None = None,
) -> ScenarioOutcome:
    produce_fn = produce or loadgen.produce_synthetic
    total = loadgen.LOAD_RECORDS

    with ctx.step("load") as s:
        e0 = stream_executors(retry(ctx.sleep, clients.k8s.list_pods))
        bronze_0 = prom(ctx, clients, BRONZE_ROWS_QUERY)
        silver_0 = prom(ctx, clients, SILVER_BATCHES_QUERY)
        new_tx_0 = prom(ctx, clients, NEW_TX_QUERY)
        if bronze_0 is None or silver_0 is None or new_tx_0 is None:
            msg = "Không đọc được số liệu Spark từ Prometheus"
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)

        as_of = int(retry(ctx.sleep, clients.metrics_api.health)["as_of"])
        producer = clients.kafka.open_producer()

        def stop_producer() -> None:
            producer.purge()
            producer.flush(5)

        ctx.on_cleanup(stop_producer)
        t_load = ctx.mono()
        delivered = produce_fn(
            producer,
            "transfers.v1",
            total,
            as_of,
            rng=random.Random(),
            check_stop=ctx.check_stop,
            on_progress=lambda sent: ctx.set_step_detail(
                "load", f"Đã gửi {fmt(sent)}/{fmt(total)} giao dịch giả"
            ),
        )
        if delivered < total:
            msg = f"Chỉ gửi được {fmt(delivered)}/{fmt(total)} giao dịch giả vào Kafka"
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)
        ctx.add_sample(float(total), e0)
        secs = max(0.1, ctx.mono() - t_load)
        s.detail = f"{fmt(total)} giao dịch giả trong {secs:.0f}s ({fmt(total / secs)}/giây)"

    load_end = ctx.mono()
    max_exec = e0
    end_exec = e0

    def set_facts(drain_s: float | None = None) -> None:
        ctx.set_fact("Giao dịch giả", fmt(total))
        ctx.set_fact("Executor lúc đầu", str(e0))
        ctx.set_fact("Executor cao nhất", str(max_exec))
        ctx.set_fact("Executor lúc kết thúc", str(end_exec))
        if drain_s is None:
            ctx.set_fact("Thời gian xử lý hết", "-")
            ctx.set_fact("Tốc độ xử lý", "-")
        else:
            ctx.set_fact("Thời gian xử lý hết", f"{drain_s:.0f}s")
            ctx.set_fact("Tốc độ xử lý", f"{fmt(total / drain_s)} giao dịch/giây")

    def sample(step_id: str) -> tuple[int, float | None, bool]:
        nonlocal max_exec, end_exec
        n = stream_executors(retry(ctx.sleep, clients.k8s.list_pods))
        max_exec = max(max_exec, n)
        end_exec = n
        bronze_now = prom(ctx, clients, BRONZE_ROWS_QUERY)
        if bronze_now is None:
            return n, None, False
        if bronze_now < bronze_0:
            return n, None, True
        done = bronze_now - bronze_0
        remaining = max(0.0, total - done)
        ctx.add_sample(remaining, n)
        ctx.set_step_detail(step_id, f"{n} executor · còn {fmt(remaining)} bản ghi")
        return n, done, False

    scaled = False
    with ctx.step("scale_up") as s:
        while ctx.mono() - load_end < 600.0:
            ctx.sleep(5.0)
            n, _done, reset = sample("scale_up")
            if reset:
                set_facts()
                s.fail(_RESTART_MSG)
                return ScenarioOutcome(passed=False, result=_RESTART_MSG)
            if n > e0:
                scaled = True
                s.detail = f"Từ {e0} lên {n} executor sau {ctx.mono() - load_end:.0f}s"
                break
        if not scaled:
            set_facts()
            msg = f"Quá 600 giây Spark chưa tăng executor (vẫn {e0})"
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)

    drained = False
    drain_s = 0.0
    last_done = 0.0
    with ctx.step("drain") as s:
        drain_start = ctx.mono()
        while ctx.mono() - drain_start < 1500.0:
            ctx.sleep(5.0)
            _n, done, reset = sample("drain")
            if reset:
                set_facts()
                s.fail(_RESTART_MSG)
                return ScenarioOutcome(passed=False, result=_RESTART_MSG)
            if done is not None:
                last_done = done
                if done >= total:
                    drained = True
                    drain_s = max(0.1, ctx.mono() - load_end)
                    break

        if not drained:
            set_facts()
            rem_txt = fmt(max(0.0, total - last_done))
            msg = f"Quá 1500 giây Spark chưa xử lý hết (còn {rem_txt} bản ghi)"
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)

        ctx.set_step_detail("drain", "Chờ silver_gold chạy qua phần bronze mới")
        silver_start = ctx.mono()
        silver_batches = 0.0
        silver_ok = False
        while True:
            silver_now = prom(ctx, clients, SILVER_BATCHES_QUERY)
            if silver_now is not None:
                if silver_now < silver_0:
                    set_facts()
                    s.fail(_RESTART_MSG)
                    return ScenarioOutcome(passed=False, result=_RESTART_MSG)
                silver_batches = silver_now - silver_0
                if silver_batches >= 1:
                    silver_ok = True
                    break
            if ctx.mono() - silver_start >= 600.0:
                break
            ctx.sleep(5.0)

        if not silver_ok:
            set_facts()
            msg = "Quá 600 giây silver_gold không chạy lô nào qua phần bronze mới"
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)
        # Chờ thêm 2 nhịp 15 giây để silver_gold đọc nốt lần ghi bronze cuối
        ctx.sleep(30.0)

        new_tx_1 = prom(ctx, clients, NEW_TX_QUERY)
        if new_tx_1 is None:
            set_facts(drain_s)
            msg = "Không đọc được pipeline_new_transactions_total từ Prometheus"
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)
        if new_tx_1 < new_tx_0:
            set_facts(drain_s)
            s.fail(_RESTART_MSG)
            return ScenarioOutcome(passed=False, result=_RESTART_MSG)
        delta = new_tx_1 - new_tx_0
        if delta >= total * 0.01:
            set_facts(drain_s)
            msg = f"Giao dịch giả lọt vào silver ({fmt(delta)} giao dịch mới)"
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)

        set_facts(drain_s)
        s.detail = f"Xử lý hết sau {drain_s:.0f}s"

    # Spark streaming không tự trả executor (lô 15 giây giữ mọi executor bận): khởi động lại
    # driver để về 1 executor, máy Spot rảnh sẽ được Cluster Autoscaler tắt sau 10 phút
    with ctx.step("reset") as s:
        old_uid = pod_uid(clients.k8s.get_pod(STREAM_DRIVER))
        t_reset = ctx.mono()
        clients.k8s.delete_pod(STREAM_DRIVER)
        # Chỉ chờ driver mới và 1 executor của nó: executor driver cũ xin dở có thể kẹt lại
        after = 0
        while True:
            ctx.sleep(5.0)
            pods = retry(ctx.sleep, clients.k8s.list_pods)
            driver = next((p for p in pods if is_spark_driver(p)), None)
            app = _labels(driver).get("spark-app-selector")
            mine = [p for p in pods if _labels(p).get("spark-app-selector") == app]
            after = stream_executors(mine)
            new = driver is not None and pod_uid(driver) != old_uid and is_ready(driver)
            if new and after >= 1:
                break
            if ctx.mono() - t_reset >= 420.0:
                msg = "Quá 420 giây Spark driver chưa chạy lại sau khi trả executor"
                s.fail(msg)
                return ScenarioOutcome(passed=False, result=msg)
        ctx.set_fact("Executor sau khi trả về", str(after))
        s.detail = f"Driver chạy lại sau {ctx.mono() - t_reset:.0f}s, còn {after} executor"

    rate = total / drain_s
    return ScenarioOutcome(
        passed=True,
        result=(
            f"Spark tăng từ {e0} lên {max_exec} executor và xử lý hết {fmt(total)} "
            f"giao dịch giả trong {drain_s:.0f} giây (khoảng {fmt(rate)} giao dịch/giây); "
            f"giao dịch giả không vào silver/gold; sau đó trả Spark về {after} executor."
        ),
    )


def _labels(pod: dict[str, Any] | None) -> dict[str, str]:
    return ((pod or {}).get("metadata") or {}).get("labels") or {}
