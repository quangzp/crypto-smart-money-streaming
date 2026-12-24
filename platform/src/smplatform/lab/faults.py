"""Sáu kịch bản tiêm lỗi vào hạ tầng trên cụm Kubernetes."""

from __future__ import annotations

import contextlib
import logging
import secrets
from collections.abc import Callable
from typing import Any

from smplatform.lab.clients import Clients, QuorumRefusedError, is_terminating
from smplatform.lab.helpers import (
    DRILL_TOPIC,
    ReplayBaseline,
    build_whale_tx,
    capture_replay_baseline,
    compare_daily_metrics,
    ensure_system_ok,
    fmt,
    pod_uid,
    poll_alerts,
    produce_drill_batch,
    read_drill_ids,
    ready_by_label,
    ready_elapsed,
    retry,
    system_ready,
    wait_system_ok,
)
from smplatform.lab.runner import RunContext, ScenarioOutcome

log = logging.getLogger("lab.faults")


def _find_pod(pods: list[dict[str, Any]], name: str) -> dict[str, Any] | None:
    return next(
        (p for p in pods if str((p.get("metadata") or {}).get("name") or "") == name),
        None,
    )


def _resolve_redis_pod(addr: str, pods: list[dict[str, Any]]) -> str | None:
    redis_pods = [
        p
        for p in pods
        if (p.get("metadata", {}).get("labels") or {}).get("app.kubernetes.io/name") == "redis"
    ]
    for pod in redis_pods:
        if (pod.get("status") or {}).get("podIP") == addr:
            return str(pod["metadata"]["name"])
    head = addr.split(".", 1)[0]
    names = {str(p["metadata"]["name"]) for p in redis_pods}
    return head if head in names else None


def _hive_ready_ok(pods: list[dict[str, Any]] | None, old_uid: str | None) -> bool:
    if pods is None:
        return False
    ready = ready_by_label(pods, "hive-metastore")
    return len(ready) >= 2 and all(pod_uid(p) != old_uid for p in ready)


def _wait_hive_and_system(
    ctx: RunContext,
    clients: Clients,
    timeout: float,
    sleep: Callable[[float], None],
    old_uid: str | None,
) -> bool:
    deadline = ctx.mono() + timeout
    while True:
        pods = retry(sleep, clients.k8s.list_pods)
        if system_ready(pods) and _hive_ready_ok(pods, old_uid):
            return True
        if ctx.mono() >= deadline:
            return False
        sleep(2.0)


def _cassandra_refused_types() -> tuple[type[BaseException], ...]:
    try:
        from cassandra import OperationTimedOut, ReadTimeout, Unavailable

        return (QuorumRefusedError, Unavailable, ReadTimeout, OperationTimedOut)
    except ImportError:
        return (QuorumRefusedError,)


def run_kafka_quorum(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    with ctx.step("produce") as s:
        start_offsets = clients.kafka.end_offsets(DRILL_TOPIC)
        acked_ids = produce_drill_batch(ctx, clients, DRILL_TOPIC, 1000, step_id="produce")
        s.detail = f"Đã xác nhận {fmt(len(acked_ids))}/1.000"

    old_uids: dict[str, str] = {}  # chỉ ghi pod đã tắt được, để dọn dẹp không chờ pod chưa bị tắt
    with ctx.step("kill") as s:
        found: dict[str, str] = {}
        for name in ("kafka-controller-1", "kafka-controller-2"):
            pod = clients.k8s.get_pod(name)
            if pod is None:
                raise RuntimeError(f"Không tìm thấy pod {name}")
            found[name] = pod_uid(pod)
        ctx.on_cleanup(
            lambda: ensure_system_ok(ctx, clients, 300.0, ctx.cleanup_sleep, replaced=old_uids)
        )
        killed_mono = ctx.mono()
        for name, uid in found.items():
            clients.k8s.delete_pod(name)
            old_uids[name] = uid
        ctx.sleep(2.0)
        s.detail = "Đã tắt kafka-controller-1 và -2"

    with ctx.step("probe_rejected") as s:
        acked_outage = clients.kafka.probe_produce(
            DRILL_TOPIC, f"probe-{ctx.run_id}", f"probe:{ctx.run_id}:outage"
        )
        rejected = not acked_outage
        ctx.set_fact("Ghi khi còn 1 broker", "Bị từ chối" if rejected else "Vẫn ghi được")
        if not rejected:
            s.fail("Kafka vẫn cho ghi khi chỉ còn 1/3 broker")
        else:
            s.detail = "Bị từ chối (min.insync.replicas=2)"

    recovery_s: float | None = None
    with ctx.step("recover") as s:
        deadline = ctx.mono() + 300.0
        while True:
            pods = retry(ctx.sleep, clients.k8s.list_pods)
            if system_ready(pods, old_uids):
                md = retry(ctx.sleep, lambda: clients.kafka.topic_metadata(DRILL_TOPIC))
                isr_ok = len(md) == 3 and all(len(p["isrs"]) == 3 for p in md.values())
                if isr_ok and clients.kafka.probe_produce(
                    DRILL_TOPIC, f"probe-rec-{ctx.run_id}", f"probe:{ctx.run_id}:recover"
                ):
                    recovery_s = round(max(0.0, ctx.mono() - killed_mono), 1)
                    s.detail = f"ISR 3/3 + ghi lại OK sau {recovery_s:.1f}s"
                    break
            if ctx.mono() >= deadline:
                break
            ctx.sleep(2.0)

        if recovery_s is None:
            ctx.set_fact("Đã xác nhận", fmt(len(acked_ids)))
            ctx.set_fact("Mất", "-")
            s.fail("Quá 300 giây broker chưa hồi phục đủ")
            return ScenarioOutcome(
                passed=False,
                result="Quá 300 giây broker hoặc ISR chưa hồi phục đủ.",
            )

    with ctx.step("verify") as s:
        read_list = read_drill_ids(ctx, clients, DRILL_TOPIC, start_offsets, f"{ctx.run_id}:")
        lost = len(acked_ids - set(read_list))
        ctx.set_fact("Đã xác nhận", fmt(len(acked_ids)))
        ctx.set_fact("Mất", fmt(lost))

        passed = rejected and len(acked_ids) > 0 and lost == 0
        if not passed:
            reason = "Kafka vẫn cho ghi khi mất quorum" if not rejected else f"Mất {lost} bản ghi"
            s.fail(reason)
            return ScenarioOutcome(
                passed=False,
                result=f"Thất bại: {reason}.",
                recovery_s=recovery_s,
            )
        s.detail = f"Khớp {fmt(len(acked_ids))}/{fmt(len(acked_ids))}"

    return ScenarioOutcome(
        passed=True,
        result=(
            f"Kafka từ chối ghi khi còn 1/3 broker, không mất bản ghi nào "
            f"({fmt(len(acked_ids))} đã xác nhận) và hồi phục sau {recovery_s:.1f}s."
        ),
        recovery_s=recovery_s,
    )


def run_minio_node(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    prefix = f"lakehouse/_drill/lab-{ctx.run_id}/"
    acked: dict[str, bytes] = {}

    def make_payload(name: str) -> bytes:
        marker = f"lab:{ctx.run_id}:{name}:".encode()
        return marker + b"x" * (32 * 1024 - len(marker))

    def cleanup_prefix() -> None:
        try:
            clients.s3.delete_prefix(prefix)
        except Exception as exc:
            log.warning("Dọn dẹp prefix MinIO %s thất bại (bỏ qua): %s", prefix, exc)

    replaced: dict[str, str] = {}
    ctx.on_cleanup(
        lambda: ensure_system_ok(ctx, clients, 300.0, ctx.cleanup_sleep, replaced=replaced)
    )
    ctx.on_cleanup(cleanup_prefix)

    with ctx.step("seed") as s:
        for i in range(5):
            ctx.check_stop()
            path = f"{prefix}seed-{i}.bin"
            data = make_payload(f"seed-{i}")
            clients.s3.put(path, data)
            acked[path] = data
        s.detail = "Đã ghi 5 file mẫu (32 KB/file)"

    with ctx.step("kill") as s:
        victim = f"minio-{secrets.randbelow(4)}"
        pod = clients.k8s.get_pod(victim)
        if pod is None:
            raise RuntimeError(f"Không tìm thấy pod {victim}")
        old_uid = pod_uid(pod)
        killed_mono, killed_at = ctx.mono(), ctx.now()
        clients.k8s.delete_pod(victim)
        replaced[victim] = old_uid
        s.detail = f"Đã tắt {victim}"

    write_ok = 0
    write_fail = 0
    read_fail = 0
    with ctx.step("io_during_outage") as s:
        seed_paths = list(acked)
        outage_end = ctx.mono() + 45.0
        idx = 0
        while ctx.mono() < outage_end:
            ctx.check_stop()
            path = f"{prefix}outage-{idx}.bin"
            data = make_payload(f"outage-{idx}")
            try:
                clients.s3.put(path, data)
                acked[path] = data
                write_ok += 1
            except Exception as exc:
                write_fail += 1
                log.warning("Ghi MinIO lỗi khi mất node (%s): %s", path, exc)

            read_path = seed_paths[idx % len(seed_paths)]
            try:
                if clients.s3.get(read_path) != acked[read_path]:
                    read_fail += 1
            except Exception as exc:
                read_fail += 1
                log.warning("Đọc MinIO lỗi khi mất node (%s): %s", read_path, exc)

            idx += 1
            ctx.set_step_detail(
                "io_during_outage",
                f"Ghi {write_ok} OK/{write_fail} lỗi · Đọc lỗi {read_fail}",
            )
            remaining = outage_end - ctx.mono()
            if remaining > 0:
                ctx.sleep(min(1.0, remaining))
        s.detail = f"Ghi {write_ok} OK/{write_fail} lỗi · Đọc lỗi {read_fail}"

    def set_minio_facts(bad_val: str) -> None:
        ctx.set_fact("Node bị tắt", victim)
        ctx.set_fact("Ghi thành công", fmt(write_ok))
        ctx.set_fact("Ghi lỗi", fmt(write_fail))
        ctx.set_fact("Đọc lỗi khi mất node", fmt(read_fail))
        ctx.set_fact("File sai hoặc mất", bad_val)

    with ctx.step("recover") as s:
        if not wait_system_ok(ctx, clients, 300.0, ctx.sleep, replaced=replaced):
            set_minio_facts("-")
            s.fail(f"Quá 300 giây {victim} chưa Ready lại")
            return ScenarioOutcome(
                passed=False,
                result=f"Quá 300 giây {victim} chưa hồi phục đủ.",
            )
        waited = round(max(0.0, ctx.mono() - killed_mono), 1)
        new_pod = retry(ctx.sleep, lambda: clients.k8s.get_pod(victim))
        recovery_s = ready_elapsed([new_pod] if new_pod else [], killed_at, waited)
        s.detail = f"{victim} Ready lại sau {recovery_s:.1f}s"

    with ctx.step("verify") as s:
        bad = 0
        for path, expected in acked.items():
            try:
                if clients.s3.get(path) != expected:
                    bad += 1
            except Exception:
                bad += 1

        set_minio_facts(fmt(bad))

        passed = bad == 0 and write_ok > 0 and read_fail <= 2
        if not passed:
            s.fail(f"Sai/mất {bad} · ghi OK {write_ok} · đọc lỗi {read_fail}")
            return ScenarioOutcome(
                passed=False,
                result=(
                    f"Thất bại khi mất {victim}: file sai/mất={bad}, "
                    f"ghi thành công={write_ok}, đọc lỗi={read_fail}."
                ),
                recovery_s=recovery_s,
            )
        s.detail = f"Khớp {fmt(len(acked))}/{fmt(len(acked))} file"

    return ScenarioOutcome(
        passed=True,
        result=(
            f"Vẫn ghi được {fmt(write_ok)} file khi mất {victim} (đọc lỗi {read_fail}); "
            f"toàn bộ {fmt(len(acked))} file đều đọc lại đúng."
        ),
        recovery_s=recovery_s,
    )


def run_cassandra_nodes(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    killed_uids: dict[str, str] = {}
    session: Any = None
    try:
        with ctx.step("seed") as s:
            pod0 = clients.k8s.get_pod("cassandra-0")
            ip0 = (pod0 or {}).get("status", {}).get("podIP")
            if not ip0:
                raise RuntimeError("Không lấy được podIP của cassandra-0")
            drill_pw = secrets.token_hex(16)
            clients.cassandra.setup_drill_role("lab_drill", drill_pw)

            deadline = ctx.mono() + 20.0
            while True:
                try:
                    session = clients.cassandra.open_drill_session(ip0, "lab_drill", drill_pw)
                    break
                except Exception:
                    if ctx.mono() >= deadline:
                        raise
                    ctx.sleep(1.0)
            session.write(ctx.run_id, f"seed:{ctx.run_id}", consistency="QUORUM")
            s.detail = f"lab_drill → {ip0}"

        with ctx.step("kill_1") as s:
            pod2 = clients.k8s.get_pod("cassandra-2")
            if pod2 is None:
                raise RuntimeError("Không tìm thấy pod cassandra-2")
            ctx.on_cleanup(
                lambda: ensure_system_ok(
                    ctx, clients, 300.0, ctx.cleanup_sleep, replaced=killed_uids
                )
            )
            killed_mono = ctx.mono()
            uid2 = pod_uid(pod2)
            clients.k8s.delete_pod("cassandra-2")
            killed_uids["cassandra-2"] = uid2
            s.detail = "Đã tắt cassandra-2"

        ok_one_down = False
        expected_v = f"one-down:{ctx.run_id}"
        with ctx.step("one_down") as s:
            deadline = ctx.mono() + 40.0
            while True:
                try:
                    session.write(ctx.run_id, expected_v, consistency="QUORUM")
                    if session.read(ctx.run_id, consistency="QUORUM") == expected_v:
                        ok_one_down = True
                        break
                except Exception as exc:
                    log.debug("Thử lại QUORUM khi mất 1 node: %s", exc)
                if ctx.mono() >= deadline:
                    break
                ctx.sleep(2.0)
            ctx.set_fact("QUORUM khi mất 1 node", "Đọc ghi OK" if ok_one_down else "Lỗi")
            if not ok_one_down:
                s.fail("QUORUM lỗi khi mất 1/3 node")
            else:
                s.detail = "QUORUM đọc ghi bình thường"

        with ctx.step("kill_2") as s:
            pod1 = clients.k8s.get_pod("cassandra-1")
            if pod1 is None:
                raise RuntimeError("Không tìm thấy pod cassandra-1")
            uid1 = pod_uid(pod1)
            clients.k8s.delete_pod("cassandra-1")
            killed_uids["cassandra-1"] = uid1
            s.detail = "Đã tắt cassandra-1"

        q_refused = False
        one_ok = False
        refused_excs = _cassandra_refused_types()
        with ctx.step("two_down") as s:
            deadline = ctx.mono() + 40.0
            while True:
                try:
                    session.read(ctx.run_id, consistency="QUORUM")
                except refused_excs:
                    q_refused = True
                    break
                except Exception as exc:
                    log.debug("Lỗi khác khi kiểm tra từ chối QUORUM: %s", exc)
                if ctx.mono() >= deadline:
                    break
                ctx.sleep(2.0)

            valid_vals = {expected_v, f"seed:{ctx.run_id}"}
            deadline = ctx.mono() + 40.0
            while True:
                try:
                    if session.read(ctx.run_id, consistency="ONE") in valid_vals:
                        one_ok = True
                        break
                except Exception as exc:
                    log.debug("Thử lại ONE khi mất 2 node: %s", exc)
                if ctx.mono() >= deadline:
                    break
                ctx.sleep(2.0)

            ctx.set_fact("QUORUM khi mất 2 node", "Bị từ chối" if q_refused else "Không bị từ chối")
            ctx.set_fact("ONE khi mất 2 node", "Đọc được" if one_ok else "Lỗi")
            if not (q_refused and one_ok):
                s.fail(f"QUORUM từ chối={q_refused}, ONE đọc được={one_ok}")
            else:
                s.detail = "QUORUM từ chối · ONE đọc được"

        recovery_s: float | None = None
        with ctx.step("recover") as s:
            deadline = ctx.mono() + 480.0
            while True:
                pods = retry(ctx.sleep, clients.k8s.list_pods)
                if system_ready(pods, killed_uids):
                    with contextlib.suppress(Exception):
                        if session.read(ctx.run_id, consistency="QUORUM") is not None:
                            recovery_s = round(max(0.0, ctx.mono() - killed_mono), 1)
                            s.detail = f"3/3 node + QUORUM OK sau {recovery_s:.1f}s"
                            break
                if ctx.mono() >= deadline:
                    break
                ctx.sleep(2.0)

            if recovery_s is None:
                s.fail("Quá 480 giây Cassandra chưa hồi phục đủ")
                return ScenarioOutcome(
                    passed=False,
                    result="Quá 480 giây Cassandra chưa đủ 3 node và đọc QUORUM lại.",
                )

        passed = ok_one_down and q_refused and one_ok
        if not passed:
            return ScenarioOutcome(
                passed=False,
                result=(
                    f"Kết quả CAP chưa đạt (1 node: {ok_one_down}, "
                    f"QUORUM từ chối: {q_refused}, ONE: {one_ok})."
                ),
                recovery_s=recovery_s,
            )

        return ScenarioOutcome(
            passed=True,
            result=(
                f"Mất 1 node vẫn đọc ghi QUORUM; mất 2 node thì QUORUM từ chối và ONE đọc được; "
                f"đủ 3 node trở lại sau {recovery_s:.1f}s."
            ),
            recovery_s=recovery_s,
        )
    finally:
        if session is not None:
            with contextlib.suppress(Exception):
                session.close()


def run_redis_master(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    key = f"lab:drill:{ctx.run_id}"
    seed_val = f"seed:{ctx.run_id}"

    with ctx.step("seed") as s:
        old_addr = retry(ctx.sleep, clients.redis.discover_master)
        pods = retry(ctx.sleep, clients.k8s.list_pods)
        old_pod = _resolve_redis_pod(old_addr, pods)
        if old_pod is None:
            raise RuntimeError(f"Không ánh xạ được master '{old_addr}' sang pod Redis")
        old_uid = pod_uid(_find_pod(pods, old_pod))
        replicas = retry(
            ctx.sleep,
            lambda: clients.redis.set_and_wait(key, seed_val, ex=3600, replicas=1, wait_ms=2000),
        )
        s.detail = f"Master {old_pod} · WAIT={replicas}"

    replaced: dict[str, str] = {}
    with ctx.step("kill") as s:
        ctx.on_cleanup(
            lambda: ensure_system_ok(ctx, clients, 300.0, ctx.cleanup_sleep, replaced=replaced)
        )
        killed_mono = ctx.mono()
        clients.k8s.delete_pod(old_pod)
        replaced[old_pod] = old_uid
        s.detail = f"Đã tắt {old_pod}"

    new_pod: str | None = None
    failover_s: float | None = None
    api_errors = 0
    kills = 0
    with ctx.step("failover") as s:
        deadline = ctx.mono() + 90.0
        tick = 0
        while ctx.mono() < deadline:
            ctx.check_stop()
            if not clients.metrics_api.probe_overview():
                api_errors += 1

            if tick > 0 and tick % 2 == 0:
                try:
                    cur_addr = clients.redis.discover_master()
                    cur_pods = clients.k8s.list_pods()
                except Exception as exc:
                    log.debug("Chờ Sentinel bầu master mới (%s)", exc)
                    cur_addr, cur_pods = None, None

                if cur_addr is not None and cur_pods is not None:
                    cur_pod = _resolve_redis_pod(cur_addr, cur_pods)
                    if cur_pod is not None and cur_pod != old_pod and cur_addr != old_addr:
                        new_pod = cur_pod
                        failover_s = round(max(0.0, ctx.mono() - killed_mono), 1)
                        break
                    pod_now = _find_pod(cur_pods, old_pod)
                    cur_uid = pod_uid(pod_now)
                    if (
                        pod_now is not None
                        and cur_uid
                        and cur_uid != replaced[old_pod]
                        and not is_terminating(pod_now)
                        and kills < 20
                    ):
                        with contextlib.suppress(Exception):
                            clients.k8s.delete_pod(old_pod)
                            replaced[old_pod] = cur_uid
                            kills += 1

            ctx.set_step_detail("failover", f"Chờ bầu mới ({tick}s) · lỗi API {api_errors}")
            tick += 1
            ctx.sleep(1.0)

        ctx.set_fact("Master cũ", old_pod)
        ctx.set_fact("Master mới", new_pod or old_pod)
        ctx.set_fact(
            "Thời gian bầu", f"{failover_s:.1f}s" if failover_s is not None else "Không bầu mới"
        )
        ctx.set_fact("Lỗi dashboard", fmt(api_errors))
        if failover_s is None:
            s.fail("Quá 90 giây Sentinel chưa bầu master mới")
        else:
            s.detail = f"{old_pod} → {new_pod} sau {failover_s:.1f}s"

    key_kept = False
    write_ok = False
    with ctx.step("verify") as s:
        try:
            key_kept = retry(ctx.sleep, lambda: clients.redis.get_value(key)) == seed_val
        except Exception:
            key_kept = False
        try:
            retry(ctx.sleep, lambda: clients.redis.set_value(f"{key}:after", "ok", ex=3600))
            write_ok = True
        except Exception:
            write_ok = False

        ctx.set_fact("Dữ liệu cũ", "Còn nguyên" if key_kept else "Mất")
        if not (key_kept and write_ok):
            s.fail("Dữ liệu cũ mất hoặc không ghi được sau failover")
        else:
            s.detail = "Dữ liệu cũ còn nguyên · SET mới OK"

    with ctx.step("recover") as s:
        if not wait_system_ok(ctx, clients, 300.0, ctx.sleep, replaced=replaced):
            s.fail(f"Quá 300 giây {old_pod} chưa trở lại")
            return ScenarioOutcome(
                passed=False,
                result=f"Quá 300 giây {old_pod} chưa hồi phục đủ.",
            )
        recovery_s = round(max(0.0, ctx.mono() - killed_mono), 1)
        s.detail = f"{old_pod} đã trở lại sau {recovery_s:.1f}s"

    failover_ok = failover_s is not None and new_pod != old_pod
    passed = failover_ok and key_kept and write_ok and api_errors <= 1
    if not passed:
        return ScenarioOutcome(
            passed=False,
            result=(
                f"Thất bại (failover={failover_ok}, dữ liệu={key_kept}, "
                f"ghi mới={write_ok}, lỗi dashboard={api_errors})."
            ),
            recovery_s=recovery_s,
        )

    return ScenarioOutcome(
        passed=True,
        result=(
            f"Sentinel bầu {new_pod} thay {old_pod} sau {failover_s:.1f}s; "
            f"dữ liệu còn nguyên, lỗi dashboard={api_errors}."
        ),
        recovery_s=recovery_s,
    )


def run_spark_driver(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    driver_name = "smart-money-stream-driver"
    replaced: dict[str, str] = {}
    with ctx.step("baseline") as s:
        base = capture_replay_baseline(ctx, clients, s)
        if not isinstance(base, ReplayBaseline):
            return base
        metrics_before = base.metrics_before
        driver = clients.k8s.get_pod(driver_name)
        if driver is None:
            raise RuntimeError(f"Không tìm thấy pod {driver_name}")
        old_uid = pod_uid(driver)
        s.detail = f"uid={old_uid[:8]}"

    with ctx.step("kill") as s:
        ctx.on_cleanup(
            lambda: ensure_system_ok(ctx, clients, 300.0, ctx.cleanup_sleep, replaced=replaced)
        )
        killed_mono = ctx.mono()
        clients.k8s.delete_pod(driver_name)
        replaced[driver_name] = old_uid
        ctx.sleep(2.0)
        s.detail = f"Đã tắt {driver_name}"

    with ctx.step("send") as s:
        from_addr, transfer, tx_hash = build_whale_tx(ctx, clients)
        alert_offsets = retry(ctx.sleep, lambda: clients.kafka.end_offsets("alerts.v1"))
        retry(
            ctx.sleep,
            lambda: clients.kafka.produce_one(
                "transfers.v1", from_addr, transfer.model_dump_json()
            ),
        )
        s.detail = f"{tx_hash[:10]}… → transfers.v1"

    with ctx.step("recover") as s:
        if not wait_system_ok(ctx, clients, 420.0, ctx.sleep, replaced=replaced):
            s.fail("Quá 420 giây Spark driver chưa Ready lại")
            return ScenarioOutcome(
                passed=False,
                result="Quá 420 giây Spark driver chưa chạy lại.",
            )
        driver_ready_s = round(max(0.0, ctx.mono() - killed_mono), 1)
        s.detail = f"Driver Ready sau {driver_ready_s:.1f}s"

    with ctx.step("verify") as s:
        consumer = clients.kafka.open_consumer("alerts.v1", alert_offsets)
        try:
            first = poll_alerts(ctx, consumer, tx_hash, 180.0, stop_on_first=True, spark_only=True)
            alert_s = round(max(0.0, first[0][1] - killed_mono), 1) if first else None
            rest = (
                poll_alerts(ctx, consumer, tx_hash, 20.0, stop_on_first=False, spark_only=True)
                if first
                else []
            )
        finally:
            consumer.close()

        alert_count = len(first) + len(rest)
        s.detail = "Chờ 65s để hết cache Metrics API"
        ctx.sleep(65.0)
        diff_points = compare_daily_metrics(clients, metrics_before)

        ctx.set_fact("Driver chạy lại sau", f"{driver_ready_s:.1f}s")
        ctx.set_fact("Cảnh báo tới sau", f"{alert_s:.1f}s" if alert_s is not None else "Không tới")
        ctx.set_fact("Số lần xử lý", fmt(alert_count))
        ctx.set_fact("Điểm số liệu bị lệch", fmt(diff_points))

        passed = alert_count == 1 and diff_points == 0
        if not passed:
            s.fail(f"Số lần xử lý={alert_count}, điểm lệch={diff_points}")
            return ScenarioOutcome(
                passed=False,
                result=(
                    f"Thất bại: nhận {alert_count} cảnh báo (cần 1) và "
                    f"lệch {diff_points} điểm số liệu."
                ),
                recovery_s=alert_s,
            )
        s.detail = f"Đúng 1 cảnh báo · 0 điểm lệch ({alert_s:.1f}s)"

    return ScenarioOutcome(
        passed=True,
        result=(
            f"Spark driver tự chạy lại sau {driver_ready_s:.1f}s; giao dịch thử được xử lý "
            f"đúng 1 lần sau {alert_s:.1f}s và không làm lệch số liệu."
        ),
        recovery_s=alert_s,
    )


def run_hive_metastore(ctx: RunContext, clients: Clients) -> ScenarioOutcome:
    killed: dict[str, str] = {}
    with ctx.step("check") as s:
        pods = retry(ctx.sleep, clients.k8s.list_pods)
        ready_pods = ready_by_label(pods, "hive-metastore")
        if len(ready_pods) < 2:
            s.fail(f"Chỉ có {len(ready_pods)}/2 pod hive-metastore sẵn sàng")
            return ScenarioOutcome(
                passed=False,
                result=f"Hive Metastore chỉ có {len(ready_pods)}/2 bản sẵn sàng.",
            )
        victim = str(ready_pods[0]["metadata"]["name"])
        old_uid = pod_uid(ready_pods[0])
        s.detail = f"{len(ready_pods)} bản sẵn sàng"

    with ctx.step("kill") as s:

        def cleanup() -> None:
            if not _wait_hive_and_system(ctx, clients, 300.0, ctx.cleanup_sleep, killed.get("uid")):
                raise TimeoutError("Hive Metastore hoặc hệ thống chưa hồi phục đủ sau 300 giây")

        ctx.on_cleanup(cleanup)
        killed_mono, killed_at = ctx.mono(), ctx.now()
        clients.k8s.delete_pod(victim)
        killed["uid"] = old_uid
        s.detail = f"Đã tắt {victim}"

    failed_probes = 0
    with ctx.step("probe") as s:
        probe_fn = clients.tcp_probe
        if probe_fn is None:
            from smplatform.lab.clients import default_tcp_probe

            probe_fn = default_tcp_probe
        for idx in range(30):
            ctx.check_stop()
            t0 = ctx.mono()
            if not probe_fn("hive-metastore", 9083, 2.0):
                failed_probes += 1
            ctx.set_step_detail("probe", f"{idx + 1}/30 lần · lỗi {failed_probes}")
            if idx < 29:
                wait = 1.0 - (ctx.mono() - t0)
                if wait > 0:
                    ctx.sleep(wait)
        s.detail = f"30 lần kiểm tra · lỗi {failed_probes}"

    with ctx.step("recover") as s:
        recovered = _wait_hive_and_system(ctx, clients, 300.0, ctx.sleep, old_uid)
        waited = round(max(0.0, ctx.mono() - killed_mono), 1)
        ready_pods = ready_by_label(retry(ctx.sleep, clients.k8s.list_pods), "hive-metastore")
        recovery_s = ready_elapsed(ready_pods, killed_at, waited)
        ctx.set_fact("Bản bị tắt", victim)
        ctx.set_fact("Lần kiểm tra lỗi", f"{failed_probes}/30")
        if not recovered:
            s.fail("Quá 300 giây Hive Metastore chưa đủ 2 bản")
            return ScenarioOutcome(
                passed=False,
                result="Quá 300 giây Hive Metastore chưa đủ lại 2 bản.",
            )
        if failed_probes > 2:
            s.fail(f"Có {failed_probes}/30 lần kết nối lỗi (> 2)")
            return ScenarioOutcome(
                passed=False,
                result=f"Có {failed_probes}/30 lần kết nối lỗi (cho phép tối đa 2).",
                recovery_s=recovery_s,
            )
        s.detail = f"2/2 bản sẵn sàng sau {recovery_s:.1f}s"

    return ScenarioOutcome(
        passed=True,
        result=(
            f"Hive Metastore chỉ lỗi {failed_probes}/30 lần kiểm tra kết nối; "
            f"đủ lại 2 bản sau {recovery_s:.1f}s."
        ),
        recovery_s=recovery_s,
    )
