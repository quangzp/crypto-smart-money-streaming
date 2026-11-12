import ReactECharts from "echarts-for-react";
import { useState } from "react";
import { Link, useNavigate, useParams } from "react-router-dom";

import { api } from "../api/client";
import { EntityChip, ErrorBox, Loading } from "../components/ui";
import { compact, date, short, time, usdCompact } from "../lib/format";
import { useApi } from "../hooks/useApi";

const EXAMPLES = [
  { label: "Binance (ví nóng)", q: "binance" },
  { label: "Wintermute", q: "wintermute" },
  { label: "Coinbase", q: "coinbase" },
  { label: "Jump Trading", q: "jump" },
];

function WalletSearch() {
  const [value, setValue] = useState("");
  const nav = useNavigate();
  const { data: hits } = useApi(() => (value.length >= 2 ? api.search(value) : Promise.resolve([])), [value]);
  return (
    <>
      <h1>Wallet Check</h1>
      <p className="muted">Tra một ví Ethereum: nhãn thực thể, dòng tiền vào/ra, đối tác lớn nhất, giao dịch gần đây.</p>
      <div className="panel panel-pad" style={{ marginTop: 16 }}>
        <input
          className="control"
          style={{ width: "100%", height: 42, padding: "0 14px", borderRadius: 8, background: "var(--panel-2)", border: "1px solid var(--border)" }}
          placeholder="Nhập địa chỉ 0x… hoặc tên thực thể"
          value={value}
          onChange={(e) => setValue(e.target.value.trim())}
          onKeyDown={(e) => e.key === "Enter" && /^0x[0-9a-fA-F]{40}$/.test(value) && nav(`/wallet/${value.toLowerCase()}`)}
        />
        <div style={{ display: "flex", gap: 8, marginTop: 12, flexWrap: "wrap" }}>
          {EXAMPLES.map((ex) => (
            <button key={ex.q} className="chip" style={{ cursor: "pointer" }} onClick={() => setValue(ex.q)}>
              {ex.label}
            </button>
          ))}
        </div>
      </div>
      {hits && hits.length > 0 && (
        <div className="panel" style={{ marginTop: 16 }}>
          <table>
            <tbody>
              {hits.map((h) => (
                <tr key={h.address} className="clickable" onClick={() => nav(`/wallet/${h.address}`)}>
                  <td>
                    <EntityChip type={h.entity_type} />
                  </td>
                  <td className="metric-name">{h.source_tag || h.entity_name || "Ví chưa gắn nhãn"}</td>
                  <td className="addr muted">{h.address}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}

function WalletDetail({ address }: { address: string }) {
  const { data, error, loading } = useApi(() => api.wallet(address), [address]);
  if (error) return <ErrorBox message={error} />;
  if (loading || !data) return <Loading />;
  const p = data.profile;
  const name = data.label.source_tag || data.label.entity_name || "Ví chưa gắn nhãn";

  return (
    <>
      <div style={{ display: "flex", alignItems: "center", gap: 12, flexWrap: "wrap" }}>
        <h1 style={{ margin: 0 }}>{name}</h1>
        <EntityChip type={data.label.entity_type} />
        {data.label.entity_name && data.label.source_tag && <span className="chip">{data.label.entity_name}</span>}
      </div>
      <div className="addr muted" style={{ marginTop: 6 }}>
        {address} ·{" "}
        <a className="link" href={`https://etherscan.io/address/${address}`} target="_blank" rel="noreferrer">
          Etherscan
        </a>
      </div>

      {!p ? (
        <div className="panel empty" style={{ marginTop: 20 }}>
          Không có giao dịch nào của ví này với các ví đang theo dõi.
        </div>
      ) : (
        <>
          <div className="cards" style={{ marginTop: 20 }}>
            <div className="panel card stat">
              <span className="stat-label">ETH vào / ra</span>
              <span className="stat-value num">
                {compact(p.in_amount.ETH ?? 0, 2)} / {compact(p.out_amount.ETH ?? 0, 2)}
              </span>
            </div>
            <div className="panel card stat">
              <span className="stat-label">Giá trị vào / ra (mọi token)</span>
              <span className="stat-value num">
                {usdCompact(p.in_usd)} / {usdCompact(p.out_usd)}
              </span>
            </div>
            <div className="panel card stat">
              <span className="stat-label">Ròng (USD)</span>
              <span className={`stat-value num ${p.net_usd >= 0 ? "up" : "down"}`}>{usdCompact(p.net_usd)}</span>
            </div>
            <div className="panel card stat">
              <span className="stat-label">Giao dịch · hoạt động</span>
              <span className="stat-value num">{p.tx_count.toLocaleString("en-US")}</span>
              <span className="muted" style={{ fontSize: 12 }}>
                {date(p.first_seen)} → {date(p.last_seen)}
              </span>
            </div>
          </div>

          <h2>Dòng tiền theo ngày (USD)</h2>
          <div className="panel chart-box">
            <ReactECharts
              style={{ height: 300 }}
              option={{
                backgroundColor: "transparent",
                tooltip: { trigger: "axis", backgroundColor: "#171b24", borderColor: "#2d3343", textStyle: { color: "#e7e9ef" } },
                legend: { top: 0, textStyle: { color: "#8a90a2" } },
                grid: { left: 64, right: 24, top: 36, bottom: 30 },
                xAxis: { type: "category", data: data.daily.map((d) => date(d.ts)), axisLabel: { color: "#8a90a2" } },
                yAxis: {
                  type: "value",
                  axisLabel: { color: "#8a90a2", formatter: (v: number) => compact(v, 1) },
                  splitLine: { lineStyle: { color: "#1c202b" } },
                },
                series: [
                  { name: "Vào", type: "bar", stack: "f", data: data.daily.map((d) => d.in_usd), itemStyle: { color: "#2ebd85" } },
                  { name: "Ra", type: "bar", stack: "f", data: data.daily.map((d) => -d.out_usd), itemStyle: { color: "#f6465d" } },
                ],
              }}
            />
          </div>

          <div className="grid-2" style={{ marginTop: 20 }}>
            <div className="panel">
              <div className="panel-pad">
                <h3>Đối tác lớn nhất</h3>
              </div>
              <table>
                <tbody>
                  {data.counterparties.slice(0, 12).map((c) => (
                    <tr key={c.address}>
                      <td>
                        <EntityChip type={c.entity_type} />
                      </td>
                      <td>
                        <Link to={`/wallet/${c.address}`} className="metric-name">
                          {c.entity_name || short(c.address)}
                        </Link>
                      </td>
                      <td className="right num muted">{c.tx_count}</td>
                      <td className="right num">{usdCompact(c.volume_usd)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            <div className="panel">
              <div className="panel-pad">
                <h3>Giao dịch gần đây</h3>
              </div>
              <table>
                <tbody>
                  {data.recent_transfers.slice(0, 12).map((t) => (
                    <tr key={`${t.tx_hash}:${t.direction}`}>
                      <td className={t.direction === "in" ? "up" : "down"} style={{ width: 40, fontWeight: 600 }}>
                        {t.direction === "in" ? "IN" : "OUT"}
                      </td>
                      <td>
                        <Link to={`/wallet/${t.counterparty}`}>{t.counterparty_entity || short(t.counterparty)}</Link>
                        <div className="muted" style={{ fontSize: 12 }}>
                          {time(t.ts)}
                        </div>
                      </td>
                      <td className="right num">
                        {compact(t.amount, 2)} {t.token}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </>
      )}
    </>
  );
}

export default function Wallet() {
  const { address } = useParams();
  return address ? <WalletDetail address={address.toLowerCase()} /> : <WalletSearch />;
}
