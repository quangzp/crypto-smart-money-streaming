export type LabComponentStatus = "ok" | "degraded" | "down";
export type LabRunStatus = "running" | "passed" | "failed" | "stopped";
export type LabStepStatus = "pending" | "running" | "done" | "failed";

export interface LabScenario {
  id: string;
  group: "flow" | "fault" | "scale";
  title: string;
  summary: string;
  expect: string;
  duration: string;
}

export interface LabComponent {
  id: string;
  name: string;
  ready: number;
  total: number;
  status: LabComponentStatus;
}

export interface LabState {
  components: LabComponent[];
  poller: { current: number | null; desired: number | null; lag: number | null };
  active_run_id: string | null;
}

export interface LabStep {
  id: string;
  title: string;
  status: LabStepStatus;
  started_at: number | null;
  finished_at: number | null;
  detail: string;
}

export interface LabSeriesPoint { t: number; lag: number | null; pods: number | null; }

export interface LabRun {
  id: string;
  scenario: string;
  title: string;
  status: LabRunStatus;
  started_at: number;
  finished_at: number | null;
  steps: LabStep[];
  facts: { label: string; value: string }[];
  series?: LabSeriesPoint[];
  series_name?: string;
  result: string;
  recovery_s: number | null;
}

export class LabError extends Error {
  status: number;
  detail: string;
  constructor(status: number, detail: string) {
    super(detail || `HTTP ${status}`);
    this.status = status;
    this.detail = detail;
  }
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers);
  const method = (init?.method ?? "GET").toUpperCase();
  if (method !== "GET" && method !== "HEAD") headers.set("X-Lab-Request", "1");
  if (init?.body && !headers.has("Content-Type")) headers.set("Content-Type", "application/json");
  let res: Response;
  try {
    res = await fetch(`/api/lab${path}`, { ...init, headers, credentials: "same-origin" });
  } catch {
    throw new LabError(0, "network");
  }
  if (!res.ok) {
    let detail = res.statusText;
    try {
      const body = (await res.json()) as { detail?: unknown };
      if (typeof body?.detail === "string") detail = body.detail;
    } catch {}
    throw new LabError(res.status, detail);
  }
  if (res.status === 204) return undefined as T;
  try {
    return (await res.json()) as T;
  } catch {
    throw new LabError(404, "invalid_json");
  }
}

export const lab = {
  session: () => request<{ authenticated: boolean }>("/session"),
  login: (password: string) => request<void>("/login", { method: "POST", body: JSON.stringify({ password }) }),
  logout: () => request<void>("/logout", { method: "POST" }),
  scenarios: () => request<LabScenario[]>("/scenarios"),
  state: () => request<LabState>("/state"),
  startRun: (scenario: string) => request<LabRun>("/runs", { method: "POST", body: JSON.stringify({ scenario }) }),
  runs: (limit = 20) => request<LabRun[]>(`/runs?limit=${limit}`),
  run: (id: string) => request<LabRun>(`/runs/${encodeURIComponent(id)}`),
  stopRun: (id: string) => request<LabRun>(`/runs/${encodeURIComponent(id)}/stop`, { method: "POST" }),
};
