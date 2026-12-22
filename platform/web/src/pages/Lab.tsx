import ReactECharts from "echarts-for-react";
import { useEffect, useRef, useState, type FormEvent } from "react";

import {
  lab, LabError, type LabComponent, type LabComponentStatus,
  type LabRun, type LabRunStatus, type LabScenario, type LabSeriesPoint, type LabState, type LabStepStatus,
} from "../api/lab";
import { Loading } from "../components/ui";
import { compact } from "../lib/format";

const GROUPS: { id: LabScenario["group"]; label: string }[] = [
  { id: "flow", label: "Luồng chạy" },
  { id: "fault", label: "Kịch bản lỗi" },
  { id: "scale", label: "Mở rộng" },
];
const NODE_STATE: Record<LabComponentStatus, { label: string; cls: string }> = {
  ok: { label: "Khỏe", cls: "up" },
  degraded: { label: "Đang phục hồi", cls: "warn" },
  down: { label: "Dừng", cls: "down" },
};
const RUN_VERDICT: Record<LabRunStatus, { label: string; cls: string }> = {
  running: { label: "Đang chạy", cls: "running" },
  passed: { label: "ĐẠT", cls: "up" },
  failed: { label: "KHÔNG ĐẠT", cls: "down" },
  stopped: { label: "Đã dừng", cls: "warn" },
};
const STEP_STATE: Record<LabStepStatus, { label: string; cls: string }> = {
  pending: { label: "Chờ", cls: "pending" },
  running: { label: "Đang chạy", cls: "running" },
  done: { label: "Xong", cls: "up" },
  failed: { label: "Lỗi", cls: "down" },
};

const formatClock = (sec: number) => {
  const s = Math.max(0, Math.floor(sec));
  return `${String(Math.floor(s / 60)).padStart(2, "0")}:${String(s % 60).padStart(2, "0")}`;
};
const formatVnTime = (ts: number) =>
  new Date(ts * 1000).toLocaleString("vi-VN", { hour12: false, timeZone: "Asia/Ho_Chi_Minh" });
const formatLag = (lag: number) =>
  Math.abs(lag) >= 1000 ? compact(lag, 1) : Number.isInteger(lag) ? String(lag) : lag.toFixed(1);
const formatStepSeconds = (start: number | null, end: number | null, now: number, status: LabStepStatus) => {
  if (start === null) return "";
  const stop = end ?? (status === "running" ? now : null);
  if (stop === null) return "";
  const sec = Math.max(0, stop - start);
  return sec < 10 && end !== null ? `${sec.toFixed(1)}s` : `${Math.round(sec)}s`;
};
const errText = (err: unknown) => (err instanceof LabError ? err.detail : err instanceof Error ? err.message : String(err));

function loginErrorMessage(err: unknown): string {
  if (err instanceof LabError) {
    if (err.status === 401) return "Sai mật khẩu";
    if (err.status === 429) return "Thử quá nhiều lần, đợi một phút rồi thử lại";
    if (err.status === 404 || err.status === 0) return "Lab chỉ mở qua link HTTPS";
    return err.detail || "Lab chỉ mở qua link HTTPS";
  }
  return "Lab chỉ mở qua link HTTPS";
}

function Glyph({ kind }: { kind: LabComponentStatus | LabStepStatus }) {
  const circle = kind === "ok" || kind === "down" || kind === "pending" || kind === "running";
  const d =
    kind === "ok" ? "M5.5 8.2L7.2 9.9L10.8 6.3"
      : kind === "done" ? "M3.5 8.5L6.5 11.5L12.5 5"
      : kind === "down" ? "M5.8 5.8L10.2 10.2M10.2 5.8L5.8 10.2"
      : kind === "failed" ? "M4.5 4.5L11.5 11.5M11.5 4.5L4.5 11.5"
      : kind === "degraded" ? "M8 2.5L14 13H2ZM8 6.5V9.5" : "";
  return (
    <svg width="13" height="13" viewBox="0 0 16 16" fill={kind === "running" ? "currentColor" : "none"} stroke={kind === "running" ? "none" : "currentColor"} strokeWidth="2" aria-hidden>
      {circle && <circle cx="8" cy="8" r={kind === "running" ? 4.5 : 5.5} />}
      {d && <path d={d} />}
    </svg>
  );
}

function FlowArrow() {
  return (
    <span className="lab-arrow" aria-hidden>
      <svg width="14" height="14" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="2">
        <path d="M3 8H13M9.5 4.5L13 8L9.5 11.5" />
      </svg>
    </span>
  );
}

export function LoginForm({ initialError, onSuccess }: { initialError: string; onSuccess: () => void }) {
  const [password, setPassword] = useState("");
  const [error, setError] = useState(initialError);
  const [busy, setBusy] = useState(false);

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError("");
    try {
      await lab.login(password);
      setPassword("");
      onSuccess();
    } catch (err) {
      setError(loginErrorMessage(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="panel panel-pad lab-login">
      <h1>Phòng thí nghiệm hệ thống</h1>
      <p className="muted">Các kịch bản ở đây tắt và làm chậm dịch vụ thật trên AWS, nên cần mật khẩu.</p>
      <form onSubmit={submit} className="lab-login-form">
        <label htmlFor="lab-password">Mật khẩu</label>
        <input id="lab-password" type="password" autoComplete="current-password" value={password} onChange={(e) => setPassword(e.target.value)} autoFocus />
        {error && <div className="lab-error" role="alert">{error}</div>}
        <button type="submit" className="lab-btn primary" disabled={busy}>Đăng nhập</button>
      </form>
    </div>
  );
}

function MapNode({ node, poller }: { node: LabComponent; poller?: LabState["poller"] }) {
  const st = NODE_STATE[node.status] ?? NODE_STATE.down;
  return (
    <div className={`lab-node ${st.cls}`}>
      <div className="lab-node-head">
        <span className="lab-node-name">{node.name}</span>
        <span className="lab-node-count num">{node.ready}/{node.total}</span>
      </div>
      <div className={`lab-node-state ${st.cls}`}><Glyph kind={node.status} /><span>{st.label}</span></div>
      {node.id === "poller" && poller && (poller.desired !== null || poller.lag !== null) && (
        <div className="lab-node-meta num">
          {poller.desired !== null && <span>Mục tiêu: {poller.desired}</span>}
          {poller.lag !== null && <span>Lag: {formatLag(poller.lag)}</span>}
        </div>
      )}
    </div>
  );
}

export function SystemMap({ state }: { state: LabState | null }) {
  if (!state) return <div className="panel panel-pad lab-map"><Loading /></div>;
  const byId = new Map(state.components.map((c) => [c.id, c]));
  const [minio, cassandra, apiNode, redis] = ["minio", "cassandra", "api", "redis"].map((id) => byId.get(id));

  return (
    <div className="panel panel-pad lab-map">
      <div className="lab-map-grid">
        {["simulator", "poller", "kafka", "spark"].map((id) => {
          const node = byId.get(id);
          return node ? (
            <div key={id} className="lab-map-step">
              <MapNode node={node} poller={id === "poller" ? state.poller : undefined} />
              <FlowArrow />
            </div>
          ) : null;
        })}
        {(minio || cassandra) && (
          <div className="lab-map-step">
            <div className="lab-map-stack">
              {minio && <MapNode node={minio} />}
              {cassandra && <MapNode node={cassandra} />}
            </div>
            <FlowArrow />
          </div>
        )}
        {apiNode && <div className="lab-map-end"><MapNode node={apiNode} /></div>}
        {redis && <div className="lab-map-side"><MapNode node={redis} /></div>}
      </div>
    </div>
  );
}

export function ScenarioList({ scenarios, runs = [], disabled, cardError, onStart }: {
  scenarios: LabScenario[];
  runs?: LabRun[];
  disabled: boolean;
  cardError: { id: string; message: string } | null;
  onStart: (id: string) => void;
}) {
  const [openId, setOpenId] = useState<string | null>(null);
  const [confirmId, setConfirmId] = useState<string | null>(null);
  useEffect(() => { if (disabled) setConfirmId(null); }, [disabled]);

  const lastVerdict = new Map<string, LabRunStatus>();
  for (const r of runs) {
    if (r.status !== "running" && !lastVerdict.has(r.scenario)) lastVerdict.set(r.scenario, r.status);
  }
  const start = (id: string) => { setConfirmId(null); setOpenId(id); onStart(id); };

  return (
    <div className="lab-scenarios">
      {GROUPS.map((g) => {
        const items = scenarios.filter((s) => s.group === g.id);
        if (!items.length) return null;
        return (
          <section className="lab-group" key={g.id}>
            <h3>{g.label}</h3>
            <div className="panel">
              {items.map((s) => {
                const open = openId === s.id;
                const confirming = confirmId === s.id;
                const verdict = lastVerdict.get(s.id);
                const badge = verdict ? RUN_VERDICT[verdict] : null;
                return (
                  <div className="lab-scenario" key={s.id}>
                    <div className="lab-scenario-head">
                      <div className="lab-scenario-main">
                        <button
                          type="button"
                          className="lab-scenario-title"
                          aria-expanded={open}
                          onClick={() => setOpenId((cur) => (cur === s.id ? null : s.id))}
                        >
                          <svg className="lab-chevron" width="12" height="12" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden>
                            <path d="M6 4L10 8L6 12" />
                          </svg>
                          <span>{s.title}</span>
                        </button>
                        <span className="muted lab-scenario-dur">{s.duration}</span>
                      </div>
                      <div className="lab-scenario-actions">
                        {badge && <span className={`badge lab-badge-sm ${badge.cls}`}>{badge.label}</span>}
                        {!confirming && (
                          <button
                            type="button"
                            className="lab-btn primary lab-btn-sm"
                            disabled={disabled}
                            onClick={() => (s.group === "flow" && s.id !== "batch_finalize" ? start(s.id) : setConfirmId(s.id))}
                          >
                            Chạy
                          </button>
                        )}
                      </div>
                    </div>
                    {open && (
                      <div className="lab-scenario-detail">
                        <p className="lab-scenario-summary">{s.summary}</p>
                        <p className="lab-scenario-expect"><strong>Kỳ vọng:</strong> {s.expect}</p>
                      </div>
                    )}
                    {cardError?.id === s.id && <div className="lab-error" role="alert">{cardError.message}</div>}
                    {confirming && (
                      <div className="lab-confirm">
                        <span>{s.id === "batch_finalize" ? "Job này ghi số liệu đã chốt lên dashboard. Chạy?" : "Chạy trên hệ thống thật?"}</span>
                        <div className="lab-confirm-actions">
                          <button type="button" className="lab-btn danger" disabled={disabled} onClick={() => start(s.id)}>Chạy ngay</button>
                          <button type="button" className="lab-btn" onClick={() => setConfirmId(null)}>Hủy</button>
                        </div>
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          </section>
        );
      })}
    </div>
  );
}

function ScaleSeriesChart({ series, seriesName }: { series: LabSeriesPoint[]; seriesName?: string }) {
  const metricName = seriesName || "Lag";
  let minT = Infinity;
  let maxT = -Infinity;
  for (const p of series) {
    const ms = p.t * 1000;
    if (ms < minT) minT = ms;
    if (ms > maxT) maxT = ms;
  }
  maxT = Math.max(maxT, minT + 1000);
  const timeAxis = (gridIndex: number, showLabel: boolean) => ({
    type: "time", gridIndex, min: minT, max: maxT,
    axisLabel: showLabel ? { color: "#8a90a2", fontSize: 11 } : { show: false },
    axisTick: { show: showLabel }, axisLine: { lineStyle: { color: "#2d3343" } }, splitLine: { show: false },
  });

  return (
    <div className="lab-chart">
      <ReactECharts
        style={{ height: 220 }}
        notMerge
        option={{
          backgroundColor: "transparent", animation: false,
          tooltip: { trigger: "axis", axisPointer: { type: "line" }, backgroundColor: "#171b24", borderColor: "#2d3343", textStyle: { color: "#e7e9ef", fontSize: 12 } },
          axisPointer: { link: [{ xAxisIndex: "all" }] },
          grid: [{ left: 50, right: 14, top: 24, height: 76 }, { left: 50, right: 14, top: 124, height: 64 }],
          xAxis: [timeAxis(0, false), timeAxis(1, true)],
          yAxis: [
            { type: "value", gridIndex: 0, name: "Pods", nameGap: 8, min: 0, max: 6, interval: 2, nameTextStyle: { color: "#8a90a2", fontSize: 11 }, axisLabel: { color: "#8a90a2", fontSize: 11 }, splitLine: { lineStyle: { color: "#1c202b" } } },
            { type: "value", gridIndex: 1, name: metricName, nameGap: 8, min: 0, minInterval: 1, splitNumber: 2, nameTextStyle: { color: "#8a90a2", fontSize: 11 }, axisLabel: { color: "#8a90a2", fontSize: 11 }, splitLine: { lineStyle: { color: "#1c202b" } } },
          ],
          series: [
            { name: "Pods", type: "line", step: "end", xAxisIndex: 0, yAxisIndex: 0, showSymbol: false, lineStyle: { width: 2, color: "#7b6cff" }, itemStyle: { color: "#7b6cff" }, data: series.map((p) => [p.t * 1000, p.pods]) },
            { name: metricName, type: "line", xAxisIndex: 1, yAxisIndex: 1, showSymbol: false, lineStyle: { width: 1.8, color: "#f0b90b" }, itemStyle: { color: "#f0b90b" }, data: series.map((p) => [p.t * 1000, p.lag]) },
          ],
        }}
      />
    </div>
  );
}

export function RunPanel({ run, stopping, actionError, onStop }: {
  run: LabRun | null; stopping: boolean; actionError: string | null; onStop: (id: string) => void;
}) {
  const [nowSec, setNowSec] = useState(() => Date.now() / 1000);
  useEffect(() => {
    if (run?.status !== "running") return;
    setNowSec(Date.now() / 1000);
    const timer = window.setInterval(() => setNowSec(Date.now() / 1000), 1000);
    return () => window.clearInterval(timer);
  }, [run?.id, run?.status]);

  if (!run) return <div className="panel panel-pad lab-run-empty">Chọn một kịch bản để bắt đầu.</div>;
  const verdict = RUN_VERDICT[run.status] ?? RUN_VERDICT.stopped;
  const elapsed = run.finished_at !== null ? Math.max(0, run.finished_at - run.started_at) : run.status === "running" ? Math.max(0, nowSec - run.started_at) : 0;

  return (
    <div className="panel panel-pad lab-run">
      <div className="lab-run-head">
        <div>
          <h2 className="lab-run-title">{run.title}</h2>
          <div aria-live="polite"><span className={`badge lab-verdict ${verdict.cls}`}>{verdict.label}</span></div>
        </div>
        <div className="lab-clock num">{formatClock(elapsed)}</div>
      </div>
      {run.status === "running" && (
        <div>
          <button type="button" className="lab-btn danger" disabled={stopping} onClick={() => onStop(run.id)}>
            {stopping ? "Đang khôi phục…" : "Dừng và khôi phục"}
          </button>
        </div>
      )}
      {actionError && <div className="lab-error" role="alert">{actionError}</div>}
      {(run.result || run.recovery_s !== null) && (
        <div className={`lab-result ${verdict.cls}`}>
          {run.result && <p>{run.result}</p>}
          {run.recovery_s !== null && <p className="lab-recovery num">Phục hồi sau {Math.round(run.recovery_s)} giây</p>}
        </div>
      )}
      {run.series && run.series.length > 0 && <ScaleSeriesChart series={run.series} seriesName={run.series_name} />}
      {run.steps.length > 0 && (
        <ol className="lab-steps">
          {run.steps.map((s) => {
            const st = STEP_STATE[s.status] ?? STEP_STATE.pending;
            const dur = formatStepSeconds(s.started_at, s.finished_at, nowSec, s.status);
            return (
              <li key={s.id} className="lab-step">
                <span className={`lab-step-badge ${st.cls}`}><Glyph kind={s.status} /><span>{st.label}</span></span>
                <span className="lab-step-body">
                  <span className="lab-step-title">{s.title}</span>
                  {s.detail && <span className="lab-step-detail">{s.detail}</span>}
                </span>
                {dur && <span className="lab-step-time num">{dur}</span>}
              </li>
            );
          })}
        </ol>
      )}
      {run.facts.length > 0 && (
        <dl className="lab-facts">
          {run.facts.map((f, i) => (
            <div className="lab-fact" key={`${f.label}-${i}`}><dt>{f.label}</dt><dd className="num">{f.value}</dd></div>
          ))}
        </dl>
      )}
    </div>
  );
}

export function RunHistory({ runs, selectedId, onSelect }: { runs: LabRun[]; selectedId: string | null; onSelect: (id: string) => void; }) {
  return (
    <section className="lab-history">
      <h2>Lịch sử</h2>
      <div className="panel">
        {runs.length === 0 ? (
          <div className="empty">Chưa có lần chạy nào.</div>
        ) : (
          <div className="table-scroll">
            <table>
              <thead>
                <tr><th>Thời gian</th><th>Kịch bản</th><th>Kết quả</th><th className="right">Thời lượng</th><th className="right">Phục hồi</th></tr>
              </thead>
              <tbody>
                {runs.map((r) => {
                  const v = RUN_VERDICT[r.status] ?? RUN_VERDICT.stopped;
                  const dur = r.finished_at !== null ? formatClock(r.finished_at - r.started_at) : "-";
                  const rec = r.recovery_s !== null ? `${Math.round(r.recovery_s)} giây` : "-";
                  return (
                    <tr key={r.id} className={`clickable${r.id === selectedId ? " lab-row-active" : ""}`} onClick={() => onSelect(r.id)}>
                      <td className="num muted">{formatVnTime(r.started_at)}</td>
                      <td>
                        <button type="button" className="lab-row-btn" onClick={(e) => { e.stopPropagation(); onSelect(r.id); }}>{r.title}</button>
                      </td>
                      <td><span className={`badge ${v.cls}`}>{v.label}</span></td>
                      <td className="right num">{dur}</td>
                      <td className="right num">{rec}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </section>
  );
}

export default function Lab() {
  const [auth, setAuth] = useState<"checking" | "login" | "ready">("checking");
  const [loginError, setLoginError] = useState("");
  const [scenarios, setScenarios] = useState<LabScenario[]>([]);
  const [state, setState] = useState<LabState | null>(null);
  const [runs, setRuns] = useState<LabRun[]>([]);
  const [selection, setSelection] = useState<{ id: string; seq: number } | null>(null);
  const [selectedRun, setSelectedRun] = useState<LabRun | null>(null);
  const [pollError, setPollError] = useState(false);
  const [starting, setStarting] = useState(false);
  const [stoppingId, setStoppingId] = useState<string | null>(null);
  const [cardError, setCardError] = useState<{ id: string; message: string } | null>(null);
  const [runActionError, setRunActionError] = useState<string | null>(null);
  const [stateBump, setStateBump] = useState(0);
  const [runsBump, setRunsBump] = useState(0);
  const seenActiveId = useRef<string | null>(null);
  const runPanelRef = useRef<HTMLDivElement>(null);

  const resetToLogin = (msg = "") => {
    seenActiveId.current = null;
    setAuth("login"); setLoginError(msg); setState(null); setScenarios([]); setRuns([]);
    setSelection(null); setSelectedRun(null); setPollError(false); setStarting(false);
    setStoppingId(null); setCardError(null); setRunActionError(null);
  };
  const onPollErr = (err: unknown) => {
    if (err instanceof LabError && err.status === 401) { resetToLogin(); return true; }
    setPollError(true);
    return false;
  };

  useEffect(() => {
    let cancelled = false;
    lab.session().then(
      (s) => { if (!cancelled) { setLoginError(""); setAuth(s.authenticated ? "ready" : "login"); } },
      (err) => { if (!cancelled) { setLoginError(err instanceof LabError && (err.status === 404 || err.status === 0) ? "Lab chỉ mở qua link HTTPS" : ""); setAuth("login"); } },
    );
    return () => { cancelled = true; };
  }, []);

  useEffect(() => {
    if (auth !== "ready") return;
    let cancelled = false;
    lab.scenarios().then((d) => { if (!cancelled) setScenarios(d); }, (e) => { if (!cancelled) onPollErr(e); });
    return () => { cancelled = true; };
  }, [auth]);

  useEffect(() => {
    if (auth !== "ready") return;
    let cancelled = false;
    lab.runs(50).then((d) => { if (!cancelled) { setRuns(d); setPollError(false); } }, (e) => { if (!cancelled) onPollErr(e); });
    return () => { cancelled = true; };
  }, [auth, runsBump]);

  const isRunActive = Boolean(state?.active_run_id || selectedRun?.status === "running");
  const stateIntervalMs = isRunActive ? 2000 : 10000;

  useEffect(() => {
    if (auth !== "ready") return;
    let cancelled = false;
    let timer: number | undefined;
    const poll = async () => {
      try {
        const next = await lab.state();
        if (cancelled) return;
        setState(next);
        setPollError(false);
      } catch (e) { if (cancelled || onPollErr(e)) return; }
      if (!cancelled) timer = window.setTimeout(poll, stateIntervalMs);
    };
    void poll();
    return () => { cancelled = true; if (timer !== undefined) window.clearTimeout(timer); };
  }, [auth, stateIntervalMs, stateBump]);

  useEffect(() => {
    if (auth !== "ready" || !state) return;
    const activeId = state.active_run_id;
    if (activeId && activeId !== seenActiveId.current) {
      seenActiveId.current = activeId;
      setSelection((p) => ({ id: activeId, seq: (p?.seq ?? 0) + 1 }));
      setRunsBump((n) => n + 1);
    } else if (!activeId && seenActiveId.current !== null) {
      seenActiveId.current = null;
      setRunsBump((n) => n + 1);
    }
  }, [auth, state]);

  useEffect(() => {
    if (auth !== "ready" || !selection) return;
    let cancelled = false;
    let timer: number | undefined;
    const targetId = selection.id;
    let wasRunning = seenActiveId.current === targetId;
    const load = async () => {
      try {
        const run = await lab.run(targetId);
        if (cancelled) return;
        setSelectedRun(run);
        setPollError(false);
        if (run.status === "running") {
          wasRunning = true;
          timer = window.setTimeout(load, 1000);
        } else {
          setStoppingId((cur) => (cur === run.id ? null : cur));
          if (wasRunning) { setRunsBump((n) => n + 1); setStateBump((n) => n + 1); }
        }
      } catch (e) {
        if (cancelled || onPollErr(e)) return;
        timer = window.setTimeout(load, 1000);
      }
    };
    void load();
    return () => { cancelled = true; if (timer !== undefined) window.clearTimeout(timer); };
  }, [auth, selection]);

  const handleStart = async (id: string) => {
    setStarting(true); setCardError(null); setRunActionError(null);
    try {
      const run = await lab.startRun(id);
      seenActiveId.current = run.id;
      setSelectedRun(run);
      setStoppingId(null);
      setSelection((p) => ({ id: run.id, seq: (p?.seq ?? 0) + 1 }));
      setStateBump((n) => n + 1);
      setRunsBump((n) => n + 1);
      if (window.matchMedia("(max-width: 1100px)").matches) {
        const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
        window.requestAnimationFrame(() => {
          runPanelRef.current?.scrollIntoView({ behavior: reduce ? "auto" : "smooth", block: "start" });
        });
      }
    } catch (e) {
      if (e instanceof LabError && e.status === 401) { resetToLogin(); return; }
      setCardError({ id, message: errText(e) });
    } finally { setStarting(false); }
  };

  const handleStop = async (id: string) => {
    setStoppingId(id); setRunActionError(null);
    try {
      const updated = await lab.stopRun(id);
      setSelectedRun(updated);
      if (updated.status !== "running") {
        setStoppingId(null);
        setRunsBump((n) => n + 1);
        setStateBump((n) => n + 1);
      }
    } catch (e) {
      if (e instanceof LabError && e.status === 401) { resetToLogin(); return; }
      setStoppingId(null);
      setRunActionError(errText(e));
    }
  };

  const handleLogout = async () => {
    try { await lab.logout(); } catch {} finally { resetToLogin(); }
  };

  if (auth === "checking") return <Loading />;
  if (auth === "login") return <LoginForm initialError={loginError} onSuccess={() => setAuth("ready")} />;

  return (
    <>
      <div className="lab-head">
        <h1>Lab</h1>
        {pollError && <span className="muted lab-poll-warn">Mất kết nối, đang thử lại…</span>}
        <span className="spacer" />
        <button type="button" className="lab-link-btn" onClick={handleLogout}>Đăng xuất</button>
      </div>
      <SystemMap state={state} />
      <div className="grid-2 lab-columns">
        <ScenarioList scenarios={scenarios} runs={runs} disabled={starting || isRunActive} cardError={cardError} onStart={handleStart} />
        <div className="lab-run-wrap" ref={runPanelRef}>
          <RunPanel run={selectedRun} stopping={stoppingId === selectedRun?.id} actionError={runActionError} onStop={handleStop} />
        </div>
      </div>
      <RunHistory
        runs={runs.slice(0, 20)}
        selectedId={selectedRun?.id ?? null}
        onSelect={(id) => {
          setRunActionError(null);
          setSelection((p) => ({ id, seq: (p?.seq ?? 0) + 1 }));
        }}
      />
    </>
  );
}
