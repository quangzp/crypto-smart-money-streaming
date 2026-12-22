"""Bốn kịch bản gốc và bảng ánh xạ toàn bộ 15 kịch bản của ``smplatform.lab``."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from smplatform.lab.clients import KAFKA_PODS, Clients, is_ready
from smplatform.lab.faults import (
    run_cassandra_nodes,
    run_hive_metastore,
    run_kafka_quorum,
    run_minio_node,
    run_redis_master,
    run_spark_driver,
)
from smplatform.lab.flows import (
    run_batch_finalize,
    run_daily_batch,
    run_replay_day,
    run_scale_api,
    run_scale_spark,
)
from smplatform.lab.helpers import (
    DRILL_TOPIC,
    build_whale_tx,
    capture_replay_baseline,
    finish_replay_compare,
    fmt,
    parse_iso_ts,
    pod_uid,
    poll_alerts,
    poller_lag,
    poller_ready_count,
    produce_drill_batch,
    read_drill_ids,
    retry,
    wait_poller_replay,
    wait_spark_replay,
)
from smplatform.lab.runner import RunContext, ScenarioOutcome

DRILL_TOTAL = 30_000
DRILL_KILL_AT = 10_000
_BROKER_RE = re.compile(r"kafka-controller-\d+")


def _wait_broker_ready(ctx: RunContext, clients: Clients, pod_name: str, old_uid: str) -> None:
    deadline = ctx.mono() + 240.0
    while True:
        pod = retry(ctx.cleanup_sleep, lambda: clients.k8s.get_pod(pod_name))
        if pod is not None and pod_uid(pod) != old_uid and is_ready(pod):
            return
        if ctx.mono() >= deadline:
            raise TimeoutError(f"Broker {pod_name} chưa Ready lại sau 240 giây")
        ctx.cleanup_sleep(2.0)


def run_whale_alert(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    with ctx.step("create") as s:
        from_addr, transfer, tx_hash = build_whale_tx(ctx, clients)
        s.detail = f"5.000 ETH (${transfer.value_usd:,.0f})"

    with ctx.step("send") as s:
        alert_offsets = clients.kafka.end_offsets("alerts.v1")
        sent_mono = ctx.mono()
        clients.kafka.produce_one("transfers.v1", from_addr, transfer.model_dump_json())
        s.detail = f"{tx_hash[:10]}… → transfers.v1"

    with ctx.step("detect") as s:
        consumer = clients.kafka.open_consumer("alerts.v1", alert_offsets)
        try:
            matches = poll_alerts(ctx, consumer, tx_hash, 60.0, stop_on_first=True)
        finally:
            consumer.close()

        if not matches:
            s.fail("Quá 60 giây chưa thấy cảnh báo trên alerts.v1")
            return ScenarioOutcome(
                passed=False,
                result=f"Quá 60 giây chưa thấy cảnh báo cho giao dịch {tx_hash[:10]}….",
            )
        matched, found_mono = matches[0]
        detected_ts = parse_iso_ts(matched.get("detected_at"))
        if detected_ts is not None:
            s.finished_at = detected_ts

    with ctx.step("verify") as s:
        latency_s = max(0.0, found_mono - sent_mono)
        severity = str(matched.get("severity") or "")
        from_entity = matched.get("from_entity") or "Wintermute"
        to_entity = matched.get("to_entity") or "Binance"
        ctx.set_fact("Từ/Tới", f"{from_entity} → {to_entity}")
        ctx.set_fact("Giá trị", f"5.000 ETH (${float(transfer.value_usd):,.0f})")
        ctx.set_fact("Mức", severity)
        ctx.set_fact("Thời gian phát hiện", f"{latency_s:.1f}s")
        ctx.set_fact("Mã giao dịch", f"{tx_hash[:10]}…{tx_hash[-6:]}")
        s.detail = f"{severity} · {matched.get('dataset_id', '')}"

    return ScenarioOutcome(
        passed=True,
        result=f"Cảnh báo {severity} đã tới alerts.v1 sau {latency_s:.1f}s.",
    )


def _leader_pod(meta_p0: dict[str, Any]) -> str:
    host = str(meta_p0.get("leader_host") or "")
    match = _BROKER_RE.search(host)
    if match:
        name = match.group(0)
    else:
        leader_id = meta_p0.get("leader")
        name = f"kafka-controller-{leader_id}"
    if name not in KAFKA_PODS:
        raise RuntimeError(f"Không xác định được broker leader hợp lệ từ '{host}'")
    return name


def run_kafka_broker(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    with ctx.step("check_isr") as s:
        md = clients.kafka.topic_metadata(DRILL_TOPIC)
        if len(md) != 3 or not all(
            len(p["replicas"]) == 3 and len(p["isrs"]) == 3 for p in md.values()
        ):
            s.fail("Topic chưa đủ 3 partition hoặc thiếu ISR")
            return ScenarioOutcome(
                passed=False,
                result=f"Topic {DRILL_TOPIC} chưa đủ 3 bản sao in-sync.",
            )
        start_offsets = clients.kafka.end_offsets(DRILL_TOPIC)
        s.detail = "3 partition · ISR 3/3"

    victim = ""
    old_uid = ""
    killed_mono = 0.0

    def maybe_kill(item_num: int) -> None:
        nonlocal victim, old_uid, killed_mono
        if item_num != DRILL_KILL_AT:
            return
        with ctx.step("kill") as ks:
            meta = retry(ctx.sleep, lambda: clients.kafka.topic_metadata(DRILL_TOPIC))
            victim = _leader_pod(meta[0])
            pod = clients.k8s.get_pod(victim)
            if pod is None:
                raise RuntimeError(f"Không tìm thấy pod {victim}")
            old_uid = pod_uid(pod)
            ctx.on_cleanup(lambda v=victim, u=old_uid: _wait_broker_ready(ctx, clients, v, u))
            killed_mono = ctx.mono()
            clients.k8s.delete_pod(victim)
            ks.detail = f"Đã tắt {victim}"

    with ctx.step("produce") as s:
        acked_ids = produce_drill_batch(
            ctx,
            clients,
            DRILL_TOPIC,
            DRILL_TOTAL,
            step_id="produce",
            on_item=maybe_kill,
        )
        s.detail = f"Đã gửi {fmt(DRILL_TOTAL)}, xác nhận {fmt(len(acked_ids))}"

    recovery_s: float | None = None
    with ctx.step("recover") as s:
        deadline = killed_mono + 240.0
        while ctx.mono() < deadline:
            ctx.check_stop()
            pod = retry(ctx.sleep, lambda: clients.k8s.get_pod(victim))
            pod_ok = pod is not None and pod_uid(pod) != old_uid and is_ready(pod)
            md = retry(ctx.sleep, lambda: clients.kafka.topic_metadata(DRILL_TOPIC))
            isr_ok = len(md) == 3 and all(len(p["isrs"]) == 3 for p in md.values())
            if pod_ok and isr_ok:
                recovery_s = round(max(0.0, ctx.mono() - killed_mono), 1)
                s.detail = f"{victim} Ready + ISR 3/3 sau {recovery_s:.1f}s"
                break
            ctx.sleep(1.0)
        if recovery_s is None:
            s.fail("Quá 240 giây broker hoặc ISR chưa hồi phục đủ")
            return ScenarioOutcome(
                passed=False,
                result=f"Quá 240 giây {victim} chưa Ready lại đủ 3 bản sao.",
            )

    with ctx.step("verify") as s:
        read_list = read_drill_ids(ctx, clients, DRILL_TOPIC, start_offsets, f"{ctx.run_id}:")
        read_set = set(read_list)
        lost = len(acked_ids - read_set)
        dups = len(read_list) - len(read_set)
        md = clients.kafka.topic_metadata(DRILL_TOPIC)
        isr_full = len(md) == 3 and all(len(p["isrs"]) == 3 for p in md.values())

        ctx.set_fact("Đã xác nhận", f"{fmt(len(acked_ids))}")
        ctx.set_fact("Đọc lại được", f"{fmt(len(read_set))}")
        ctx.set_fact("Mất", str(lost))
        ctx.set_fact("Trùng", str(dups))
        ctx.set_fact("Broker bị tắt", victim)

        passed = len(acked_ids) > 0 and lost == 0 and isr_full
        if not passed:
            s.fail(f"Mất {lost} bản ghi" if lost else "ISR chưa đủ 3")
            return ScenarioOutcome(
                passed=False,
                result=f"Đối chiếu thất bại: mất {lost} bản ghi (ISR đủ={isr_full}).",
                recovery_s=recovery_s,
            )
        s.detail = f"Khớp {fmt(len(acked_ids))}/{fmt(len(acked_ids))}"

    return ScenarioOutcome(
        passed=True,
        result=(
            f"Không mất bản ghi nào ({fmt(len(acked_ids))} đã xác nhận); "
            f"{victim} hồi phục sau {recovery_s:.1f}s."
        ),
        recovery_s=recovery_s,
    )


def run_bad_source(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    with ctx.step("baseline") as s:
        base_or_fail = capture_replay_baseline(ctx, clients, s)
        if isinstance(base_or_fail, ScenarioOutcome):
            return base_or_fail
        base = base_or_fail

    with ctx.step("inject") as s:
        clients.proxy.set_faults(
            {
                "corrupt_rate": 0.05,
                "duplicate_rate": 0.3,
                "reorder": True,
                "error_rate": 0.05,
                "error_status": 500,
                "seed": 7,
            }
        )
        rewound = clients.redis.rewind_cursors(7200)
        if rewound == 0:
            raise RuntimeError("Không tìm thấy cursor của poller trong Redis")
        s.detail = f"Đã lùi {rewound} cursor 7.200 block"

    with ctx.step("poller") as s:
        done, resent, dlq_delta = wait_poller_replay(
            ctx, clients, base.transfers_before, base.dlq_before
        )
        proxy_stats = clients.proxy.stats()
        clients.proxy.reset()
        if not done:
            s.fail("Quá 180 giây poller chưa xử lý xong")
            return ScenarioOutcome(
                passed=False,
                result="Poller chưa xử lý xong dữ liệu lỗi trong 180 giây.",
            )
        s.detail = f"Gửi lại {fmt(resent)} · DLQ +{fmt(dlq_delta)}"

    with ctx.step("spark") as s:
        done, _bronze_delta, _bronze_done, err = wait_spark_replay(
            ctx, clients, base, resent, require_bronze=False
        )
        if not done:
            msg = err or "Spark chưa xử lý hết dữ liệu gửi lại trong 240 giây."
            s.fail(err or "Quá 240 giây Spark chưa xử lý hết")
            return ScenarioOutcome(passed=False, result=msg)
        s.detail = "Bronze lag = 0"

    with ctx.step("compare") as s:
        res = finish_replay_compare(ctx, clients, base, s)
        if isinstance(res, ScenarioOutcome):
            return res
        new_tx_delta, diff_points = res
        err_500 = int(proxy_stats.get("error_500", 0))

        ctx.set_fact("Bản ghi gửi lại", f"{fmt(resent)}")
        ctx.set_fact("Token giả vào hàng cách ly", f"{fmt(dlq_delta)}")
        ctx.set_fact("Lỗi 500 đã chèn", f"{fmt(err_500)}")
        ctx.set_fact("Giao dịch mới ghi vào kho", f"{fmt(new_tx_delta)}")
        ctx.set_fact("Điểm số liệu bị lệch", f"{fmt(diff_points)}")

        passed = dlq_delta > 0 and new_tx_delta == 0 and diff_points == 0
        if not passed:
            reasons = []
            if dlq_delta <= 0:
                reasons.append("DLQ không tăng")
            if new_tx_delta != 0:
                reasons.append(f"thêm {new_tx_delta} giao dịch vào kho")
            if diff_points != 0:
                reasons.append(f"lệch {diff_points} điểm số liệu")
            msg = "Thất bại: " + ", ".join(reasons) + "."
            s.fail(msg)
            return ScenarioOutcome(passed=False, result=msg)
        s.detail = "Số liệu trùng khớp hoàn toàn"

    return ScenarioOutcome(
        passed=True,
        result=(
            f"Đã cách ly {fmt(dlq_delta)} token giả vào DLQ và loại {fmt(resent)} bản ghi gửi lại; "
            "số liệu dashboard không đổi."
        ),
    )


def run_scale_poller(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    max_pods = 0
    max_lag = 0.0

    def sample(step_id: str | None = None) -> tuple[float | None, int]:
        nonlocal max_pods, max_lag
        lag = poller_lag(ctx, clients)
        current, desired = retry(ctx.sleep, lambda: clients.k8s.get_hpa("keda-hpa-poller"))
        ready_pods = retry(ctx.sleep, lambda: poller_ready_count(clients))
        ctx.add_sample(lag, current if current is not None else ready_pods)
        max_pods = max(max_pods, ready_pods)
        if lag is not None:
            max_lag = max(max_lag, lag)
        if step_id == "scale_up":
            ctx.set_step_detail(
                "scale_up",
                f"{ready_pods}/6 pod (HPA {current}/{desired}), lag {lag or 0:.0f}",
            )
        elif step_id == "drain":
            ctx.set_step_detail("drain", f"Lag còn {lag or 0:.0f} block")
        return lag, ready_pods

    with ctx.step("overload") as s:
        clients.proxy.set_faults({"latency_ms": 4000})
        rewound = clients.redis.rewind_cursors(7200)
        if rewound == 0:
            raise RuntimeError("Không tìm thấy cursor của poller trong Redis")
        sample()
        s.detail = f"latency=4000ms · lùi {rewound} cursor"

    scale_time_s: float | None = None
    with ctx.step("scale_up") as s:
        start = ctx.mono()
        last_rewind = start
        rewinds = 0
        saw_high = False
        while ctx.mono() - start < 480.0:
            ctx.sleep(5.0)
            lag, ready_pods = sample("scale_up")
            if lag is not None and lag >= 100:
                saw_high = True
            if ready_pods >= 6:
                scale_time_s = round(ctx.mono() - start, 1)
                s.detail = f"Đạt 6 pod sau {scale_time_s:.1f}s"
                break
            if (
                rewinds < 3
                and lag is not None
                and lag < 100
                and (saw_high or ctx.mono() - last_rewind >= 30.0)
            ):
                clients.redis.rewind_cursors(7200)
                rewinds += 1
                last_rewind = ctx.mono()
                saw_high = False

        if scale_time_s is None:
            s.fail("Quá 480 giây poller chưa lên đủ 6 pod")
            return ScenarioOutcome(
                passed=False,
                result="KEDA chưa tăng đủ 6 pod poller trong 480 giây.",
                recovery_s=None,
            )

    with ctx.step("drain") as s:
        clients.proxy.reset()
        start_drain = ctx.mono()
        drained = False
        while ctx.mono() - start_drain < 180.0:
            ctx.sleep(5.0)
            lag, _ready_pods = sample("drain")
            if lag is not None and lag == 0:
                drained = True
                break

        ctx.set_fact("Số pod cao nhất", str(max_pods))
        ctx.set_fact("Lag cao nhất", f"{fmt(max_lag)} block")
        ctx.set_fact("Thời gian lên 6 pod", f"{scale_time_s:.1f}s")
        if not drained:
            s.fail("Quá 180 giây lag chưa về 0")
            return ScenarioOutcome(
                passed=False,
                result="Đã tăng lên 6 pod nhưng lag chưa về 0 trong 180 giây.",
                recovery_s=None,
            )
        s.detail = "Lag đã về 0"

    return ScenarioOutcome(
        passed=True,
        result=(
            "KEDA đã tăng poller lên 6 pod và xử lý hết dữ liệu dồn; "
            "KEDA sẽ tự giảm về 2 pod sau khoảng 13 phút."
        ),
        recovery_s=None,
    )


SCENARIO_FUNCS: dict[str, Callable[[RunContext, Clients], ScenarioOutcome]] = {
    "whale_alert": run_whale_alert,
    "replay_day": run_replay_day,
    "daily_batch": run_daily_batch,
    "batch_finalize": run_batch_finalize,
    "kafka_broker": run_kafka_broker,
    "kafka_quorum": run_kafka_quorum,
    "bad_source": run_bad_source,
    "minio_node": run_minio_node,
    "cassandra_nodes": run_cassandra_nodes,
    "redis_master": run_redis_master,
    "spark_driver": run_spark_driver,
    "hive_metastore": run_hive_metastore,
    "scale_poller": run_scale_poller,
    "scale_spark": run_scale_spark,
    "scale_api": run_scale_api,
}
