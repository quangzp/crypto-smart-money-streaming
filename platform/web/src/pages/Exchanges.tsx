import ReactECharts from "echarts-for-react";
import { useNavigate } from "react-router-dom";

import { api } from "../api/client";
import { ErrorBox, Loading } from "../components/ui";
import { compact, date } from "../lib/format";
import { useApi } from "../hooks/useApi";

const PALETTE = ["#7b6cff", "#f0b90b", "#2ebd85", "#3d8bfd", "#f6465d", "#20c4cb", "#e07bff", "#ff9f43", "#9aa0ad", "#5ad1a0", "#c56cf0", "#ffcf5c"];

function Signed({ v }: { v: number | null }) {
  if (v === null) return <span className="muted">-</span>;
  return <span className={`num ${v > 0 ? "down" : v < 0 ? "up" : "flat"}`}>{(v > 0 ? "+" : "") + compact(v, 2)}</span>;
}

export default function Exchanges() {
  const { data, error, loading } = useApi(api.exchanges, [], 60_000);
  const nav = useNavigate();
  if (error) return <ErrorBox message={error} />;
  if (loading || !data) return <Loading />;

  const series = Object.entries(data.netflow_by_day.series).map(([name, values], i) => ({
    name,
    type: "bar",
    stack: "netflow",
    data: values,
    itemStyle: { color: PALETTE[i % PALETTE.length] },
    emphasis: { focus: "series" },
  }));

  return (
    <>
      <h1>Exchange Breakdown</h1>
      <p className="muted">
        Dòng ETH theo từng sàn (ví sàn trong danh bạ). Netflow dương (đỏ) = nạp ròng lên sàn; âm (xanh) = rút ròng.
        {data.reserve_relative && " Reserve là giá trị tương đối (Δ từ đầu kỳ theo dõi)."}
      </p>
      <p className="muted" style={{ fontSize: 12.5 }}>
        ⚠ Mỗi sàn có hàng chục ví nóng (ví nhận lệnh gom nạp, ví chi trả rút…); hệ thống chỉ theo dõi một phần
        → netflow / reserve sàn là <strong>ước lượng theo độ phủ ví</strong>, có thể lệch về một chiều. Dòng
        tiền quỹ và “quỹ → sàn” (trang Funds, Alerts) đáng tin hơn: ví quỹ được theo dõi đủ hai chiều.
      </p>

      <div className="panel" style={{ marginTop: 16 }}>
        <table>
          <thead>
            <tr>
              <th>Sàn</th>
              <th className="right">Ví theo dõi</th>
              <th className="right">Reserve (ETH)</th>
              <th className="right">Reserve 7d</th>
              <th className="right">Netflow 24h</th>
              <th className="right">Inflow 24h</th>
              <th className="right">Outflow 24h</th>
            </tr>
          </thead>
          <tbody>
            {data.rows.map((r) => (
              <tr key={r.entity} className="clickable" onClick={() => nav(`/asset/eth/metric/exchange_netflow`)}>
                <td className="metric-name">{r.entity}</td>
                <td className="right num muted">{r.wallets}</td>
                <td className="right num">{compact(r.reserve, 2)}</td>
                <td className="right">
                  <Signed v={r.reserve_change_7d} />
                </td>
                <td className="right">
                  <Signed v={r.netflow_24h} />
                </td>
                <td className="right num">{compact(r.inflow_24h, 2)}</td>
                <td className="right num">{compact(r.outflow_24h, 2)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <h2>Netflow theo sàn — 30 ngày</h2>
      <div className="panel chart-box">
        <ReactECharts
          style={{ height: 420 }}
          option={{
            backgroundColor: "transparent",
            tooltip: { trigger: "axis", backgroundColor: "#171b24", borderColor: "#2d3343", textStyle: { color: "#e7e9ef" } },
            legend: { top: 0, type: "scroll", textStyle: { color: "#8a90a2" } },
            grid: { left: 64, right: 24, top: 40, bottom: 40 },
            xAxis: { type: "category", data: data.netflow_by_day.days.map(date), axisLabel: { color: "#8a90a2" } },
            yAxis: {
              type: "value",
              axisLabel: { color: "#8a90a2", formatter: (v: number) => compact(v, 1) },
              splitLine: { lineStyle: { color: "#1c202b" } },
            },
            series,
          }}
        />
      </div>
    </>
  );
}
