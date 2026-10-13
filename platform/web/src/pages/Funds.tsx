import ReactECharts from "echarts-for-react";
import { useState } from "react";
import { Link, useNavigate } from "react-router-dom";

import { api } from "../api";
import { ErrorBox, Loading } from "../components/ui";
import { compact, date, short, usdCompact } from "../format";
import { useApi } from "../useApi";

const WINDOWS = ["24h", "7d", "30d", "90d"];
const PALETTE = ["#7b6cff", "#2ebd85", "#f0b90b", "#3d8bfd", "#f6465d", "#20c4cb", "#e07bff", "#ff9f43", "#9aa0ad", "#5ad1a0", "#c56cf0", "#ffcf5c"];

function Signed({ v, invert = false }: { v: number; invert?: boolean }) {
  // Quỹ: netflow dương = tích lũy (xanh). Sàn thì ngược lại — tham số invert dành cho cột "→ sàn"
  const good = invert ? v < 0 : v > 0;
  return <span className={`num ${v === 0 ? "flat" : good ? "up" : "down"}`}>{(v > 0 ? "+" : "") + compact(v, 2)}</span>;
}

export default function Funds() {
  const [win, setWin] = useState("7d");
  const [selected, setSelected] = useState<string[]>([]);
  const nav = useNavigate();
  const { data, error, loading } = useApi(() => api.funds(win, selected), [win, selected.join(",")], 60_000);

  const toggle = (f: string) => setSelected((s) => (s.includes(f) ? s.filter((x) => x !== f) : [...s, f]));
  if (error) return <ErrorBox message={error} />;

  const series = data
    ? Object.entries(data.netflow_by_day.series).map(([name, values], i) => ({
        name,
        type: "bar",
        stack: "netflow",
        data: values,
        itemStyle: { color: PALETTE[i % PALETTE.length] },
        emphasis: { focus: "series" },
      }))
    : [];
  const totals = data?.rows.reduce(
    (a, r) => ({ inflow: a.inflow + r.inflow, outflow: a.outflow + r.outflow, toEx: a.toEx + r.to_exchange }),
    { inflow: 0, outflow: 0, toEx: 0 },
  );

  return (
    <>
      <h1>Smart Money — Funds &amp; Market Makers</h1>
      <p className="muted">
        Dòng ETH của ví quỹ đầu tư / market maker (FUND_MM) trong danh bạ. Inflow = gom về ví quỹ; Outflow = chuyển đi
        (nạp sàn, OTC). Chọn một hoặc nhiều quỹ để lọc.
      </p>

      <div className="toolbar">
        <div className="seg">
          {WINDOWS.map((w) => (
            <button key={w} className={win === w ? "on" : ""} onClick={() => setWin(w)}>
              {w.toUpperCase()}
            </button>
          ))}
        </div>
        {selected.length > 0 && (
          <button className="chip" style={{ cursor: "pointer" }} onClick={() => setSelected([])}>
            Bỏ lọc ({selected.length}) ✕
          </button>
        )}
      </div>

      <div className="panel panel-pad" style={{ display: "flex", flexWrap: "wrap", gap: 8 }}>
        {(data?.funds ?? []).map((f) => (
          <button
            key={f}
            className="chip"
            onClick={() => toggle(f)}
            style={{
              cursor: "pointer",
              color: selected.includes(f) ? "var(--text)" : undefined,
              background: selected.includes(f) ? "var(--accent-soft)" : undefined,
              borderColor: selected.includes(f) ? "var(--accent)" : undefined,
            }}
          >
            {f}
          </button>
        ))}
      </div>

      {loading && !data && <Loading />}
      {data && totals && (
        <>
          <div className="cards" style={{ marginTop: 16 }}>
            <div className="panel card stat">
              <span className="stat-label">Inflow ({win})</span>
              <span className="stat-value num">{compact(totals.inflow, 2)} ETH</span>
            </div>
            <div className="panel card stat">
              <span className="stat-label">Outflow ({win})</span>
              <span className="stat-value num">{compact(totals.outflow, 2)} ETH</span>
            </div>
            <div className="panel card stat">
              <span className="stat-label">Netflow ({win})</span>
              <span className="stat-value">
                <Signed v={totals.inflow - totals.outflow} />
              </span>
            </div>
            <div className="panel card stat">
              <span className="stat-label">Quỹ → sàn ({win})</span>
              <span className="stat-value num down">{compact(totals.toEx, 2)} ETH</span>
            </div>
          </div>

          <div className="panel" style={{ marginTop: 16 }}>
            <table>
              <thead>
                <tr>
                  <th>Quỹ / MM</th>
                  <th className="right">Ví</th>
                  <th className="right">Inflow</th>
                  <th className="right">Outflow</th>
                  <th className="right">Netflow</th>
                  <th className="right">→ Sàn</th>
                </tr>
              </thead>
              <tbody>
                {data.rows.map((r) => (
                  <tr key={r.entity} className="clickable" onClick={() => toggle(r.entity)}>
                    <td>
                      <span className="metric-name">{r.entity}</span>
                      {!r.active && <span className="chip" style={{ marginLeft: 8 }}>không hoạt động</span>}
                    </td>
                    <td className="right num muted">{r.wallets}</td>
                    <td className="right num">{compact(r.inflow, 2)}</td>
                    <td className="right num">{compact(r.outflow, 2)}</td>
                    <td className="right">
                      <Signed v={r.netflow} />
                    </td>
                    <td className="right num">{r.to_exchange ? compact(r.to_exchange, 2) : <span className="muted">-</span>}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          <h2>Netflow theo quỹ (ngày)</h2>
          <div className="panel chart-box">
            {series.length === 0 ? (
              <div className="empty">Không có dòng tiền quỹ trong khoảng đã chọn.</div>
            ) : (
              <ReactECharts
                style={{ height: 380 }}
                notMerge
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
            )}
          </div>

          {data.wallets.length > 0 && (
            <>
              <h2>Ví của quỹ đã chọn</h2>
              <div className="panel">
                <table>
                  <thead>
                    <tr>
                      <th>Ví</th>
                      <th>Địa chỉ</th>
                      <th className="right">Vào (USD)</th>
                      <th className="right">Ra (USD)</th>
                      <th className="right">Giao dịch</th>
                    </tr>
                  </thead>
                  <tbody>
                    {data.wallets.map((w) => (
                      <tr key={w.address} className="clickable" onClick={() => nav(`/wallet/${w.address}`)}>
                        <td className="metric-name">{w.source_tag || w.entity_name}</td>
                        <td className="addr muted">{short(w.address)}</td>
                        <td className="right num up">{usdCompact(w.in_usd)}</td>
                        <td className="right num down">{usdCompact(w.out_usd)}</td>
                        <td className="right num muted">{w.tx_count}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </>
          )}
          <p className="note">
            Xem thêm: <Link to="/asset/eth/metric/fund_netflow" className="link">biểu đồ Smart Money Netflow</Link> ·{" "}
            <Link to="/alerts" className="link">cảnh báo quỹ nạp sàn ≥ $1M</Link>
          </p>
        </>
      )}
    </>
  );
}
