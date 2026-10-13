import ReactECharts from "echarts-for-react";

import type { Status } from "../api";
import { pct, tone } from "../format";

const STATUS_LABEL: Record<Status, string> = { bullish: "Bullish", neutral: "Neutral", bearish: "Bearish" };

export function StatusBadge({ status }: { status: Status }) {
  return <span className={`badge ${status}`}>{STATUS_LABEL[status]}</span>;
}

export function Change({ value }: { value: number | null | undefined }) {
  return <span className={`num ${tone(value)}`}>{pct(value)}</span>;
}

export function EthLogo({ size = 44 }: { size?: number }) {
  return (
    <svg className="asset-logo" width={size} height={size} viewBox="0 0 44 44" aria-hidden>
      <circle cx="22" cy="22" r="22" fill="#2a2f45" />
      <path d="M22 7l-8.5 14.2L22 26.4l8.5-5.2z" fill="#b6aeff" />
      <path d="M22 28.2l-8.5-5.1L22 37l8.5-13.9z" fill="#7b6cff" />
    </svg>
  );
}

// Sparkline 7 ngày như cột "Chart: 7d" của CryptoQuant: xanh nếu cuối > đầu, đỏ nếu ngược lại.
export function Sparkline({ data, width = 140, height = 40 }: { data: number[]; width?: number; height?: number }) {
  if (data.length < 2) return <span className="muted">-</span>;
  const up = data[data.length - 1] >= data[0];
  const color = up ? "#2ebd85" : "#f6465d";
  return (
    <ReactECharts
      style={{ width, height }}
      opts={{ renderer: "svg" }}
      option={{
        animation: false,
        grid: { left: 0, right: 0, top: 2, bottom: 2 },
        xAxis: { type: "category", show: false, data: data.map((_, i) => i) },
        yAxis: { type: "value", show: false, scale: true },
        series: [
          {
            type: "line",
            data,
            symbol: "none",
            lineStyle: { width: 1.5, color },
            areaStyle: {
              color: {
                type: "linear", x: 0, y: 0, x2: 0, y2: 1,
                colorStops: [{ offset: 0, color: color + "55" }, { offset: 1, color: color + "00" }],
              },
            },
          },
        ],
      }}
    />
  );
}

export function Loading() {
  return <div className="loading">Đang tải…</div>;
}

export function ErrorBox({ message }: { message: string }) {
  return <div className="error">Không tải được dữ liệu: {message}</div>;
}

export function EntityChip({ type }: { type: string }) {
  const label: Record<string, string> = { CEX: "Sàn", FUND_MM: "Quỹ / MM", OTHER: "Khác", UNKNOWN: "Chưa gắn nhãn" };
  return <span className={`chip ${type}`}>{label[type] ?? type}</span>;
}
