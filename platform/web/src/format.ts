// Định dạng số kiểu CryptoQuant: 14.8984M · 4.2547K · +0.18%

export function compact(v: number | null | undefined, digits = 4): string {
  if (v === null || v === undefined || Number.isNaN(v)) return "-";
  const abs = Math.abs(v);
  const units: [number, string][] = [
    [1e12, "T"],
    [1e9, "B"],
    [1e6, "M"],
    [1e3, "K"],
  ];
  for (const [n, s] of units) {
    if (abs >= n) return `${(v / n).toFixed(digits)}${s}`;
  }
  if (abs !== 0 && abs < 0.01) return v.toFixed(6);
  return v.toFixed(abs < 10 ? 4 : 2);
}

export function usd(v: number | null | undefined, digits = 0): string {
  if (v === null || v === undefined) return "-";
  return "$" + v.toLocaleString("en-US", { maximumFractionDigits: digits, minimumFractionDigits: digits });
}

export function usdCompact(v: number | null | undefined): string {
  if (v === null || v === undefined) return "-";
  return (v < 0 ? "-$" : "$") + compact(Math.abs(v), 2);
}

export function pct(v: number | null | undefined, digits = 2): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return "-";
  return `${v > 0 ? "+" : ""}${v.toFixed(digits)}%`;
}

export function tone(v: number | null | undefined): "up" | "down" | "flat" {
  if (v === null || v === undefined || v === 0) return "flat";
  return v > 0 ? "up" : "down";
}

export function metricValue(v: number | null, unit: string): string {
  if (v === null) return "-";
  if (unit === "ratio") return v.toFixed(4);
  if (unit === "%") return `${v.toFixed(4)}%`;
  if (unit === "count") return v.toFixed(0);
  if (unit === "USD") return usd(v, 2);
  return compact(v);
}

export function time(ts: number): string {
  return new Date(ts * 1000).toLocaleString("vi-VN", { hour12: false, timeZone: "UTC" }) + " UTC";
}

export function date(ts: number): string {
  return new Date(ts * 1000).toISOString().slice(0, 10);
}

export function short(addr: string): string {
  return addr ? `${addr.slice(0, 6)}…${addr.slice(-4)}` : "";
}
