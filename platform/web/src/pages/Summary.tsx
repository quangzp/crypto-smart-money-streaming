import { Link, useNavigate } from "react-router-dom";

import { api, type MetricRow, type Overview, type Summary as SummaryData } from "../api/client";
import MetricChart from "../components/MetricChart";
import { Change, EthLogo, ErrorBox, Loading, Sparkline, StatusBadge } from "../components/ui";
import { compact, metricValue, pct, short, time, tone, usd, usdCompact } from "../lib/format";
import { useApi } from "../hooks/useApi";

function Header({ overview: o }: { overview: Overview | null }) {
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
    </div>
  );
}

function FundPressure({ data }: { data: SummaryData }) {
  const find = (id: string) => data.metrics.find((m) => m.id === id);
  const toEx = find("fund_to_exchange");
  const whales = find("whale_alerts");
  const netflow = find("fund_netflow");
  const v = toEx?.value ?? null;
  const headline =
    v === null
      ? "Chưa đủ dữ liệu để kết luận"
      : v > 0
        ? `24h qua, quỹ chuyển ${compact(v, 2)} ETH lên sàn`
        : "24h qua, chưa thấy quỹ nào chuyển ETH lên sàn";

  return (
    <div className="panel panel-pad lead-panel">
      <div className="lead-label muted">Quỹ lớn có đang chuyển ETH lên sàn không?</div>
      <div className="lead-head">
        <div className="lead-title">{headline}</div>
        {whales && <StatusBadge status={whales.status} />}
      </div>
      <div className="lead-kpis">
        <Link to="/asset/eth/metric/fund_to_exchange" className="lead-kpi">
          <span className="stat-label">Quỹ → sàn (24h)</span>
          <span className="lead-kpi-value num">{v !== null ? `${compact(v, 2)} ETH` : "-"}</span>
          <span className="lead-sub muted">
            <span className="num">{pct(toEx?.change_24h_pct)}</span> so với 24h trước
          </span>
        </Link>
        <Link to="/asset/eth/metric/whale_alerts" className="lead-kpi">
          <span className="stat-label">Cảnh báo từ $1M (24h)</span>
          <span className="lead-kpi-value num">
            {whales?.value !== null && whales?.value !== undefined ? metricValue(whales.value, "count") : "-"}
          </span>
        </Link>
        <Link to="/asset/eth/metric/fund_netflow" className="lead-kpi">
          <span className="stat-label">Dòng tiền ròng của quỹ (24h)</span>
          <span className={`lead-kpi-value num ${tone(netflow?.value)}`}>
            {netflow?.value !== null && netflow?.value !== undefined
              ? `${netflow.value > 0 ? "+" : ""}${compact(netflow.value, 2)} ETH`
              : "-"}
          </span>
          {netflow?.status_reason && <span className="lead-sub muted">{netflow.status_reason}</span>}
        </Link>
      </div>
      <div className="note" style={{ marginTop: 0 }}>
        24h tính tới {time(data.as_of)}. Chuyển lên sàn thường là bước chuẩn bị bán, không chắc chắn là đã bán.
      </div>
    </div>
  );
}

function LatestAlerts() {
  const { data, error, loading } = useApi(() => api.alerts(25), [], 30_000);
  const items = (data?.items ?? []).filter((a) => a.signal_state !== "retracted").slice(0, 5);

  return (
    <div className="panel">
      <div className="panel-pad panel-head">
        <h3>Cảnh báo mới nhất</h3>
        <Link to="/alerts" className="link" style={{ fontSize: 13 }}>
          Xem tất cả →
        </Link>
      </div>
      {error && <ErrorBox message={error} />}
      {loading && !data && <Loading />}
      {data && items.length === 0 && <div className="empty">-</div>}
      {items.length > 0 && (
        <div className="table-scroll">
          <table>
            <tbody>
              {items.map((a) => (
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
      )}
    </div>
  );
}

function TopFunds() {
  const { data, error, loading } = useApi(() => api.funds("7d", []), [], 60_000);
  const rows = (data?.rows ?? [])
    .filter((r) => r.to_exchange > 0)
    .sort((a, b) => b.to_exchange - a.to_exchange)
    .slice(0, 5);
  const max = rows[0]?.to_exchange ?? 0;

  return (
    <div className="panel">
      <div className="panel-pad panel-head">
        <h3>
          <Link to="/asset/eth/funds" className="panel-title-link">
            Quỹ nạp lên sàn nhiều nhất (7 ngày)
          </Link>
        </h3>
      </div>
      {error && <ErrorBox message={error} />}
      {loading && !data && <Loading />}
      {data && rows.length === 0 && <div className="empty">Không có quỹ nào nạp lên sàn trong 7 ngày.</div>}
      {rows.length > 0 && (
        <div className="fund-bars">
          {rows.map((r) => (
            <div className="fund-bar-row" key={r.entity}>
              <div className="fund-bar-meta">
                <span className="metric-name">{r.entity}</span>
                <span className="num">{compact(r.to_exchange, 2)} ETH</span>
              </div>
              <div className="fund-bar-track">
                <div className="fund-bar-fill" style={{ width: `${max ? (r.to_exchange / max) * 100 : 0}%` }} />
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

function PressureChart() {
  const { data, error, loading } = useApi(
    () => api.metric("fund_to_exchange", { entity: "all", interval: "1d", range: "30d", price: true }),
    [],
    60_000,
  );

  return (
    <>
      <h2>Quỹ → sàn và giá ETH, 30 ngày</h2>
      <div className="panel chart-box">
        {error && <ErrorBox message={error} />}
        {loading && !data && <Loading />}
        {data && (
          <MetricChart
            points={data.points}
            price={data.price}
            kind={data.metric.chart}
            unit={data.metric.unit}
            name={data.metric.name}
            height={320}
            barColor="#f0b90b"
          />
        )}
      </div>
    </>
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

export default function Summary() {
  const { data: overview } = useApi(api.overview, [], 30_000);
  const { data, error, loading } = useApi(api.summary, [], 60_000);
  const nav = useNavigate();

  return (
    <>
      <Header overview={overview} />
      {error && <ErrorBox message={error} />}
      {loading && !data && <Loading />}
      {data && (
        <>
          <FundPressure data={data} />
          <div className="grid-2 grid-wide-left">
            <LatestAlerts />
            <TopFunds />
          </div>
          <PressureChart />

          <details className="more-metrics">
            <summary>Chỉ số khác: sàn, phái sinh, thị trường</summary>
            <div className="cards stats-3">
              <div className="panel card stat">
                <span className="stat-label">Market Cap</span>
                <span className="stat-value num">{usd(overview?.market_cap_usd)}</span>
              </div>
              <div className="panel card stat">
                <span className="stat-label">Volume(24h)</span>
                <span className="stat-value num">{usd(overview?.volume_24h_usd)}</span>
              </div>
              <div className="panel card stat">
                <span className="stat-label">Circulating Supply</span>
                <span className="stat-value num">
                  {overview?.circulating_supply
                    ? `${Math.round(overview.circulating_supply).toLocaleString("en-US")} ETH`
                    : "-"}
                </span>
              </div>
            </div>

            <h2>Featured indicators</h2>
            <div className="grid-2">
              <Featured title="On-chain (Exchange & Smart Money)" rows={data.featured.onchain} />
              <Featured title="Futures Markets" rows={data.featured.futures} />
            </div>

            <h2>Trending metrics</h2>
            <div className="panel">
              <div className="table-scroll">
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
                          {metricValue(m.value, m.unit)}{" "}
                          <span className="muted">{m.value !== null && m.unit === "ETH" ? "ETH" : ""}</span>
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
            </div>
          </details>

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
