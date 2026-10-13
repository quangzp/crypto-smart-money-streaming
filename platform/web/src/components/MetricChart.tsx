import ReactECharts from "echarts-for-react";

import type { Point } from "../api";
import { compact, usd } from "../format";

interface Props {
  points: Point[];
  price?: Point[];
  kind: "bar" | "line";
  unit: string;
  name: string;
  height?: number;
}

// Biểu đồ chính kiểu CryptoQuant: chỉ số (cột xanh/đỏ theo dấu hoặc đường) + giá ETH trục phải.
export default function MetricChart({ points, price, kind, unit, name, height = 440 }: Props) {
  const series: object[] = [
    {
      name,
      type: kind,
      yAxisIndex: 0,
      data: points.map(([t, v]) =>
        kind === "bar"
          ? { value: [t * 1000, v], itemStyle: { color: v >= 0 ? "#2ebd85" : "#f6465d" } }
          : [t * 1000, v],
      ),
      symbol: "none",
      lineStyle: { width: 1.6, color: "#7b6cff" },
      itemStyle: { color: "#7b6cff" },
      barMaxWidth: 10,
    },
  ];
  if (price?.length) {
    series.push({
      name: "Giá ETH (USD)",
      type: "line",
      yAxisIndex: 1,
      data: price.map(([t, v]) => [t * 1000, v]),
      symbol: "none",
      lineStyle: { width: 1.2, color: "#c9cdd8" },
      itemStyle: { color: "#c9cdd8" },
      z: 1,
    });
  }

  return (
    <ReactECharts
      style={{ height }}
      notMerge
      option={{
        backgroundColor: "transparent",
        animationDuration: 300,
        grid: { left: 64, right: price?.length ? 70 : 24, top: 36, bottom: 64 },
        legend: { top: 0, textStyle: { color: "#8a90a2" }, icon: "roundRect" },
        tooltip: {
          trigger: "axis",
          backgroundColor: "#171b24",
          borderColor: "#2d3343",
          textStyle: { color: "#e7e9ef" },
          valueFormatter: (v: number) => (typeof v === "number" ? compact(v) : v),
        },
        xAxis: {
          type: "time",
          axisLine: { lineStyle: { color: "#2d3343" } },
          axisLabel: { color: "#8a90a2" },
          splitLine: { show: false },
        },
        yAxis: [
          {
            type: "value",
            name: unit,
            nameTextStyle: { color: "#5d6375" },
            scale: kind === "line",
            axisLabel: { color: "#8a90a2", formatter: (v: number) => compact(v, 1) },
            splitLine: { lineStyle: { color: "#1c202b" } },
          },
          {
            type: "value",
            scale: true,
            position: "right",
            axisLabel: { color: "#5d6375", formatter: (v: number) => usd(v) },
            splitLine: { show: false },
          },
        ],
        dataZoom: [
          { type: "inside" },
          { type: "slider", height: 22, bottom: 14, borderColor: "#222734", textStyle: { color: "#5d6375" } },
        ],
        series,
      }}
    />
  );
}
