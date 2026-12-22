"""Quản lý vòng đời một lượt chạy kịch bản: khóa đơn, dừng an toàn, dọn dẹp và lịch sử."""

from __future__ import annotations

import copy
import json
import logging
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from smplatform.lab.catalog import SCENARIO_BY_ID, SERIES_NAMES
from smplatform.lab.clients import Clients, is_ready, is_spark_driver, summarize_components
from smplatform.lab.loadgen import MAX_STREAM_EXECUTORS, stream_executors

log = logging.getLogger("lab.runner")


class StopRequested(Exception):
    """Báo dừng chủ động khi người dùng bấm Stop."""


class UnknownScenarioError(KeyError):
    pass


class RunAlreadyActiveError(RuntimeError):
    pass


class PrecheckError(RuntimeError):
    pass


@dataclass
class ScenarioOutcome:
    passed: bool
    result: str
    recovery_s: float | None = None


class StepHandle:
    def __init__(self) -> None:
        self.detail: str = ""
        self.finished_at: float | None = None
        self._failed: bool = False

    def fail(self, detail: str = "") -> None:
        self._failed = True
        if detail:
            self.detail = detail


class RunContext:
    def __init__(
        self,
        run_doc: dict[str, Any],
        stop_event: threading.Event,
        clock: Callable[[], float],
        monotonic: Callable[[], float],
        sleep_fn: Callable[[float], None] | None,
    ) -> None:
        self._run = run_doc
        self._lock = threading.Lock()
        self._stop = stop_event
        self._clock = clock
        self._monotonic = monotonic
        self._sleep_fn = sleep_fn
        self.cleanup_hooks: list[Callable[[], None]] = []

    @property
    def run_id(self) -> str:
        return str(self._run["id"])

    @property
    def scenario_id(self) -> str:
        return str(self._run["scenario"])

    def now(self) -> float:
        return float(self._clock())

    def mono(self) -> float:
        return float(self._monotonic())

    def check_stop(self) -> None:
        if self._stop.is_set():
            raise StopRequested("Đã dừng theo yêu cầu")

    def sleep(self, seconds: float) -> None:
        """Chờ theo từng nhịp tối đa 1 giây để nút dừng phản hồi ngay."""
        deadline = self.mono() + max(0.0, seconds)
        while True:
            self.check_stop()
            remaining = deadline - self.mono()
            if remaining <= 0:
                return
            chunk = min(1.0, remaining)
            if self._sleep_fn is not None:
                self._sleep_fn(chunk)
            else:
                self._stop.wait(chunk)
            self.check_stop()

    def cleanup_sleep(self, seconds: float) -> None:
        """Chờ trong pha dọn dẹp (không bị hủy bởi stop để bảo đảm hệ thống hồi phục)."""
        if self._sleep_fn is not None:
            self._sleep_fn(seconds)
        else:
            time.sleep(seconds)

    def on_cleanup(self, fn: Callable[[], None]) -> None:
        self.cleanup_hooks.append(fn)

    def _update_step(
        self,
        step_id: str,
        *,
        status: str | None = None,
        started_at: float | None = None,
        finished_at: float | None = None,
        detail: str | None = None,
    ) -> None:
        with self._lock:
            for step in self._run["steps"]:
                if step["id"] == step_id:
                    if status is not None:
                        step["status"] = status
                    if started_at is not None:
                        step["started_at"] = started_at
                    if finished_at is not None:
                        step["finished_at"] = finished_at
                    if detail is not None:
                        step["detail"] = detail
                    return

    def set_step_detail(self, step_id: str, detail: str) -> None:
        self._update_step(step_id, detail=detail)

    def set_step(
        self,
        step_id: str,
        status: str,
        *,
        started_at: float | None = None,
        finished_at: float | None = None,
        detail: str | None = None,
    ) -> None:
        self._update_step(
            step_id,
            status=status,
            started_at=started_at,
            finished_at=finished_at,
            detail=detail,
        )

    @contextmanager
    def step(self, step_id: str) -> Iterator[StepHandle]:
        self.check_stop()
        self._update_step(step_id, status="running", started_at=self.now())
        handle = StepHandle()
        try:
            yield handle
        except BaseException as exc:
            self._update_step(
                step_id,
                status="failed",
                finished_at=handle.finished_at if handle.finished_at is not None else self.now(),
                detail=handle.detail or str(exc)[:200],
            )
            raise
        self._update_step(
            step_id,
            status="failed" if handle._failed else "done",
            finished_at=handle.finished_at if handle.finished_at is not None else self.now(),
            detail=handle.detail or None,
        )

    def set_fact(self, label: str, value: str) -> None:
        with self._lock:
            for item in self._run["facts"]:
                if item["label"] == label:
                    item["value"] = value
                    return
            self._run["facts"].append({"label": label, "value": value})

    def add_sample(self, lag: float | None, pods: int | None) -> None:
        with self._lock:
            self._run["series"].append({"t": self.now(), "lag": lag, "pods": pods})

    def finalize(self, status: str, result: str, recovery_s: float | None = None) -> dict[str, Any]:
        with self._lock:
            self._run["status"] = status
            self._run["finished_at"] = self.now()
            self._run["result"] = result
            self._run["recovery_s"] = recovery_s
            return copy.deepcopy(self._run)

    def snapshot(self, *, include_series: bool = True) -> dict[str, Any]:
        with self._lock:
            doc = copy.deepcopy(self._run)
        if not include_series:
            doc["series"] = []
        return doc


class LabRunner:
    def __init__(
        self,
        clients: Clients,
        scenarios: dict[str, Callable[[RunContext, Clients], ScenarioOutcome]] | None = None,
        *,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] | None = None,
        state_ttl_s: float = 1.0,
    ) -> None:
        if scenarios is None:
            from smplatform.lab.scenarios import SCENARIO_FUNCS

            scenarios = SCENARIO_FUNCS
        self.clients = clients
        self._scenarios = scenarios
        self.clock = clock
        self.monotonic = monotonic
        self._sleep_fn = sleep_fn
        self._state_ttl_s = state_ttl_s

        self._start_lock = threading.Lock()
        self._run_lock = threading.Lock()
        self._cache_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._done_event = threading.Event()
        self._done_event.set()
        self._active: RunContext | None = None
        self._history: deque[dict[str, Any]] = deque(maxlen=50)
        self._state_cache: tuple[float, dict[str, Any]] | None = None

    def _lag_query(self) -> str:
        return f'max(poller_lag_blocks{{namespace="{self.clients.namespace}"}})'

    def get_state(self) -> dict[str, Any]:
        now = self.monotonic()
        with self._cache_lock:
            if self._state_cache and now - self._state_cache[0] < self._state_ttl_s:
                cached = copy.deepcopy(self._state_cache[1])
            else:
                cached = None

        if cached is None:
            try:
                pods = self.clients.k8s.list_pods()
            except Exception as exc:
                log.warning("Không lấy được danh sách pod: %s", exc)
                pods = None
            try:
                current, desired = self.clients.k8s.get_hpa("keda-hpa-poller")
            except Exception as exc:
                log.warning("Không lấy được HPA keda-hpa-poller: %s", exc)
                current, desired = None, None
            try:
                lag = self.clients.prom.query_scalar(self._lag_query())
            except Exception as exc:
                log.warning("Không lấy được poller lag từ Prometheus: %s", exc)
                lag = None

            cached = {
                "components": summarize_components(pods),
                "poller": {"current": current, "desired": desired, "lag": lag},
            }
            with self._cache_lock:
                self._state_cache = (self.monotonic(), copy.deepcopy(cached))

        with self._run_lock:
            active_id = self._active.run_id if self._active is not None else None
        cached["active_run_id"] = active_id
        return cached

    def precheck(self, scenario_id: str = "whale_alert") -> None:
        try:
            pods = self.clients.k8s.list_pods()
        except Exception as exc:
            raise PrecheckError("Không kết nối được Kubernetes API") from exc

        comps = summarize_components(pods)
        by_id = {c["id"]: c for c in comps}
        if by_id["kafka"]["ready"] < 3:
            raise PrecheckError(f"Kafka chưa đủ 3/3 pod sẵn sàng ({by_id['kafka']['ready']}/3)")
        if not any(is_spark_driver(p) and is_ready(p) for p in pods):
            raise PrecheckError("Spark driver chưa sẵn sàng")
        if by_id["poller"]["ready"] < 2:
            raise PrecheckError(
                f"Poller chưa đủ 2 pod sẵn sàng ({by_id['poller']['ready']} sẵn sàng)"
            )
        if scenario_id != "whale_alert":
            for comp in comps:
                if comp["status"] != "ok":
                    raise PrecheckError(
                        f"{comp['name']} chưa đủ pod ({comp['ready']}/{comp['total']}), "
                        "đợi hệ thống ổn định rồi chạy"
                    )
        if scenario_id == "scale_poller" and by_id["poller"]["ready"] != 2:
            n = by_id["poller"]["ready"]
            raise PrecheckError(f"Poller đang có {n} pod, đợi KEDA giảm về 2 rồi chạy")
        if scenario_id == "scale_api" and by_id["api"]["ready"] != 3:
            n = by_id["api"]["ready"]
            raise PrecheckError(f"API đang có {n} pod, đợi giảm về 3 rồi chạy")
        if scenario_id == "scale_spark":
            n = stream_executors(pods)
            if n < 1:
                raise PrecheckError("Spark streaming chưa có executor nào chạy, đợi rồi chạy lại")
            if n >= MAX_STREAM_EXECUTORS:
                raise PrecheckError(
                    f"Spark đang chạy {n} executor (tối đa {MAX_STREAM_EXECUTORS}), "
                    "đợi giảm rồi chạy"
                )
        try:
            self.clients.proxy.faults()
        except Exception as exc:
            raise PrecheckError("Faultproxy không phản hồi") from exc
        try:
            lag = self.clients.prom.query_scalar(self._lag_query())
        except Exception as exc:
            raise PrecheckError("Không đọc được lag poller từ Prometheus") from exc
        if lag is None:
            raise PrecheckError("Chưa có dữ liệu lag poller trên Prometheus")
        if lag < 0:
            raise PrecheckError("Nguồn dữ liệu vừa khởi động lại, đợi vài phút rồi chạy")
        if lag >= 100:
            raise PrecheckError(f"Lag poller đang cao ({lag:.0f} block ≥ 100)")

    def start_run(self, scenario_id: str) -> dict[str, Any]:
        meta = SCENARIO_BY_ID.get(scenario_id)
        if meta is None or scenario_id not in self._scenarios:
            raise UnknownScenarioError(f"Không tìm thấy kịch bản '{scenario_id}'")

        with self._start_lock:
            with self._run_lock:
                if self._active is not None:
                    raise RunAlreadyActiveError("Đang có một kịch bản khác chạy")
            self.precheck(scenario_id)

            run_doc = {
                "id": uuid.uuid4().hex[:12],
                "scenario": scenario_id,
                "title": meta["title"],
                "status": "running",
                "started_at": float(self.clock()),
                "finished_at": None,
                "steps": [
                    {
                        "id": sid,
                        "title": stitle,
                        "status": "pending",
                        "started_at": None,
                        "finished_at": None,
                        "detail": "",
                    }
                    for sid, stitle in meta["steps"]
                ],
                "facts": [],
                "series": [],
                "series_name": SERIES_NAMES.get(scenario_id, ""),
                "result": "",
                "recovery_s": None,
            }
            self._stop_event.clear()
            self._done_event.clear()
            ctx = RunContext(run_doc, self._stop_event, self.clock, self.monotonic, self._sleep_fn)
            with self._run_lock:
                self._active = ctx
            snap = ctx.snapshot()
            fn = self._scenarios[scenario_id]
            threading.Thread(target=self._worker, args=(ctx, fn), daemon=True).start()
            return snap

    def _worker(
        self, ctx: RunContext, fn: Callable[[RunContext, Clients], ScenarioOutcome]
    ) -> None:
        outcome: ScenarioOutcome | None = None
        unexpected: Exception | None = None
        stopped = False
        try:
            outcome = fn(ctx, self.clients)
        except StopRequested:
            stopped = True
        except Exception as exc:
            unexpected = exc
            log.exception("Kịch bản %s gặp lỗi bất ngờ", ctx.scenario_id)
        finally:
            # Luôn dọn dẹp (reset proxy + chờ broker Ready nếu có) kể cả khi stop hoặc lỗi.
            cleanup_err: Exception | None = None
            for hook in [*ctx.cleanup_hooks, self.clients.proxy.reset]:
                try:
                    hook()
                except Exception as exc:
                    if cleanup_err is None:
                        cleanup_err = exc
                    log.exception("Dọn dẹp thất bại ở kịch bản %s", ctx.scenario_id)

            if cleanup_err is not None:
                status = "failed"
                result = (
                    f"Dọn dẹp sau kịch bản thất bại "
                    f"({type(cleanup_err).__name__}): {str(cleanup_err)[:120]}"
                )
                recovery_s = outcome.recovery_s if outcome else None
            elif stopped:
                status = "stopped"
                result = "Đã dừng theo yêu cầu; hệ thống đã được khôi phục."
                recovery_s = None
            elif unexpected is not None:
                status = "failed"
                result = (
                    f"Lỗi không mong muốn ({type(unexpected).__name__}): {str(unexpected)[:120]}"
                )
                recovery_s = None
            else:
                assert outcome is not None
                status = "passed" if outcome.passed else "failed"
                result = outcome.result
                recovery_s = outcome.recovery_s

            final_doc = ctx.finalize(status, result, recovery_s)
            try:
                self.clients.redis.push_run(json.dumps(final_doc))
            except Exception as exc:
                log.warning("Không lưu được lịch sử run vào Redis: %s", exc)
            with self._run_lock:
                self._history.appendleft(final_doc)
                self._active = None
                self._done_event.set()

    def stop_run(self, run_id: str) -> dict[str, Any]:
        with self._run_lock:
            if self._active is not None and self._active.run_id == run_id:
                self._stop_event.set()
                return self._active.snapshot()
        found = self.get_run(run_id)
        if found is None:
            raise KeyError(run_id)
        return found

    def _redis_runs(self, limit: int) -> list[dict[str, Any]]:
        try:
            raw_items = self.clients.redis.list_runs(limit)
        except Exception as exc:
            log.warning("Không đọc được lịch sử run từ Redis: %s", exc)
            return []
        out: list[dict[str, Any]] = []
        for raw in raw_items:
            try:
                out.append(json.loads(raw))
            except ValueError:
                continue
        return out

    def list_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        runs: list[dict[str, Any]] = []
        seen: set[str] = set()
        with self._run_lock:
            if self._active is not None:
                active = self._active.snapshot(include_series=False)
                runs.append(active)
                seen.add(active["id"])
            mem_history = list(self._history)

        persisted = self._redis_runs(limit) or mem_history
        for item in persisted:
            rid = item.get("id")
            if rid and rid not in seen:
                seen.add(rid)
                doc = copy.deepcopy(item)
                doc["series"] = []
                runs.append(doc)
        return runs[:limit]

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._run_lock:
            if self._active is not None and self._active.run_id == run_id:
                return self._active.snapshot(include_series=True)
            for item in self._history:
                if item.get("id") == run_id:
                    return copy.deepcopy(item)
        for item in self._redis_runs(50):
            if item.get("id") == run_id:
                return item
        return None

    def wait_idle(self, timeout: float = 2.0) -> bool:
        return self._done_event.wait(timeout)
