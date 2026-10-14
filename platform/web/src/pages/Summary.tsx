import { Link, useNavigate } from "react-router-dom";

import { api, type MetricRow } from "../api/client";
import { Change, EthLogo, ErrorBox, Loading, Sparkline, StatusBadge } from "../components/ui";
import { compact, metricValue, short, time, usd, usdCompact } from "../lib/format";
import { useApi } from "../hooks/useApi";

function Header() {
  const { data: o } = useApi(api.overview, [], 30_000);
  return (
    <div className="asset-head">
      <div className="asset-id">
        <EthLogo />
        <div>
          <div className="asset-name">
            Ethereum<span>ETH</span>
          </div>
          <div className="asset-price num">{o ? usd(o.price_usd, 1) : "…"}</div>
        </div>
      </div>
      <div className="stat">
        <span className="stat-label">24h %</span>
        <span className="stat-value">
          <Change value={o?.change_24h_pct} />
        </span>
      </div>
      <div className="stat">
        <span className="stat-label">7d %</span>
        <span className="stat-value">
          <Change value={o?.change_7d_pct} />
        </span>
      </div>
      <div className="stat">
        <span className="stat-label">Market Cap</span>
        <span className="stat-value num">{usd(o?.market_cap_usd)}</span>
      </div>
      <div className="stat">
        <span className="stat-label">Volume(24h)</span>
        <span className="stat-value num">{usd(o?.volume_24h_usd)}</span>
      </div>
      <div className="stat">
        <span className="stat-label">Circulating Supply</span>
        <span className="stat-value num">
          {o?.circulating_supply ? `${Math.round(o.circulating_supply).toLocaleString("en-US")} ETH` : "-"}
        </span>
      </div>
    </div>
  );
}

function Featured({ title, rows }: { title: string; rows: MetricRow[] }) {
  const nav = useNavigate();
  return (
    <div className="panel">
      <div className="panel-pad" style={{ paddingBottom: 8 }}>
        <h3 style={{ margin: 0, color: "var(--text)" }}>{title}</h3>
      </div>
      <div className="indicator-row" style={{ cursor: "default", paddingTop: 0, paddingBottom: 8 }}>
        <span className="muted" style={{ fontSize: 12 }}>
          Indicator
        </span>
        <span className="muted" style={{ fontSize: 12 }}>
          Status(24h)
        </span>
      </div>
      {rows.map((r) => (
        <div className="indicator-row" key={r.id} onClick={() => nav(`/asset/eth/metric/${r.id}`)}>
          <div>
            <div className="indicator-title">{r.name}</div>
            <div className="indicator-reason">{r.status_reason}</div>
          </div>
          <StatusBadge status={r.status} />
        </div>
      ))}
    </div>
  );
}

function AlertsPreview() {
  const { data } = useApi(() => api.alerts(6), [], 30_000);
  if (!data?.items.length) return null;
  return (
    <>
      <h2>
        Whale-to-Exchange Alerts <Link to="/alerts" className="link" style={{ fontSize: 13, marginLeft: 8 }}>Xem tất cả →</Link>
      </h2>
      <div className="panel">
        <table>
          <tbody>
            {data.items.map((a) => (
              <tr key={`${a.tx_hash}:${a.log_index}`}>
                <td style={{ width: 90 }}>
                  <span className={`chip ${a.severity}`}>{a.severity}</span>
                </td>
                <td>
                  <Link to={`/wallet/${a.from_address}`} className="metric-name">
                    {a.from_entity}
                  </Link>{" "}
                  <span className="muted">→</span> <Link to={`/wallet/${a.to_address}`}>{a.to_entity}</Link>
                  <div className="muted addr">{short(a.from_address)} → {short(a.to_address)}</div>
                </td>
                <td className="right num">{compact(a.amount, 2)} ETH</td>
                <td className="right num">{usdCompact(a.value_usd)}</td>
                <td className="right muted" style={{ fontSize: 12.5 }}>
                  {time(a.ts)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}

export default function Summary() {
  const { data, error, loading } = useApi(api.summary, [], 60_000);
  const nav = useNavigate();

  return (
    <>
      <Header />
      {error && <ErrorBox message={error} />}
      {loading && !data && <Loading />}
      {data && (
        <>
          <h2 style={{ marginTop: 0 }}>Featured indicators</h2>
          <div className="grid-2">
            <Featured title="On-chain (Exchange & Smart Money)" rows={data.featured.onchain} />
            <Featured title="Futures Markets" rows={data.featured.futures} />
          </div>

          <h2>Trending metrics</h2>
          <div className="panel">
            <table>
              <thead>
                <tr>
                  <th className="rank">#</th>
                  <th>Metric</th>
                  <th className="right">Value</th>
                  <th className="right">24h</th>
                  <th className="right">Chart: 7d</th>
                </tr>
              </thead>
              <tbody>
                {data.metrics.map((m, i) => (
                  <tr key={m.id} className="clickable" onClick={() => nav(`/asset/eth/metric/${m.id}`)}>
                    <td className="rank num">{i + 1}</td>
                    <td>
                      <div className="metric-name">
                        {m.name}
                        {m.relative && <span className="chip" style={{ marginLeft: 8 }}>Δ từ đầu kỳ</span>}
                      </div>
                      <div className="metric-desc">{m.description}</div>
                    </td>
                    <td className="right num">
                      {metricValue(m.value, m.unit)} <span className="muted">{m.unit === "ETH" ? "ETH" : ""}</span>
                    </td>
                    <td className="right">
                      <Change value={m.change_24h_pct} />
                    </td>
                    <td className="right" style={{ width: 160 }}>
                      <div style={{ display: "inline-block" }}>
                        <Sparkline data={m.spark_7d} />
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <AlertsPreview />
          <p className="note">
            Dữ liệu on-chain tới {time(data.as_of)} · Flow tính trên {""}
            <Link to="/asset/eth/exchanges" className="link">
              các ví sàn đang theo dõi
            </Link>
            , đã loại chuyển nội bộ cùng sàn.
          </p>
        </>
      )}
    </>
  );
}
