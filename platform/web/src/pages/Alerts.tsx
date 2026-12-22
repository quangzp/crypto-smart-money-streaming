import { useState } from "react";
import { Link } from "react-router-dom";

import { api } from "../api/client";
import { ErrorBox, Loading } from "../components/ui";
import { compact, short, time, usdCompact } from "../lib/format";
import { useApi } from "../hooks/useApi";

export default function Alerts() {
  const { data, error, loading } = useApi(() => api.alerts(500), [], 30_000);
  const [fund, setFund] = useState("");
  if (error) return <ErrorBox message={error} />;
  if (loading || !data) return <Loading />;
  const funds = [...new Set(data.items.map((a) => a.from_entity))].sort();
  const items = fund ? data.items.filter((a) => a.from_entity === fund) : data.items;
  const finalized = data.finalized_through != null;

  return (
    <>
      <h1>Whale-to-Exchange Alerts</h1>
      <p className="muted">
        Quỹ / market maker (FUND_MM) chuyển ≥ $1M lên sàn (CEX) — dấu hiệu chuẩn bị bán. CRITICAL ≥ $5M. Chuyển nội bộ
        cùng thực thể đã bị loại.
      </p>
      {!finalized && (
        <p className="muted" style={{ fontSize: 12.5 }}>
          Các cảnh báo này do luồng thời gian thực phát hiện, chưa được job batch đối soát lại.
        </p>
      )}

      <div className="toolbar">
        <select className="control" value={fund} onChange={(e) => setFund(e.target.value)}>
          <option value="">Tất cả quỹ ({data.items.length} alert)</option>
          {funds.map((f) => (
            <option key={f} value={f}>
              {f}
            </option>
          ))}
        </select>
      </div>

      <div className="grid-2" style={{ gridTemplateColumns: "2fr 1fr" }}>
        <div className="panel">
          <table>
            <thead>
              <tr>
                <th>Mức</th>
                <th>Từ → Tới</th>
                <th className="right">Khối lượng</th>
                <th className="right">Giá trị</th>
                <th className="right">Thời điểm</th>
              </tr>
            </thead>
            <tbody>
              {items.map((a) => (
                <tr key={`${a.tx_hash}:${a.log_index}`}>
                  <td>
                    <span className={`chip ${a.severity}`}>{a.severity}</span>
                    {finalized && a.signal_state === "provisional" && <div className="muted">tạm thời</div>}
                    {a.signal_state === "retracted" && (
                      <div className="muted" title={a.retract_reason ?? undefined}>
                        đã rút lại
                      </div>
                    )}
                  </td>
                  <td>
                    <Link to={`/wallet/${a.from_address}`} className="metric-name">
                      {a.from_entity}
                    </Link>{" "}
                    <span className="muted">→</span>{" "}
                    <Link to={`/wallet/${a.to_address}`} className="metric-name">
                      {a.to_entity}
                    </Link>
                    <div className="addr muted">
                      {short(a.from_address)} → {short(a.to_address)} ·{" "}
                      <a className="link" href={`https://etherscan.io/tx/${a.tx_hash}`} target="_blank" rel="noreferrer">
                        tx
                      </a>
                    </div>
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
        <div className="panel">
          <div className="panel-pad">
            <h3>Thực thể xả nhiều nhất (500 alert gần nhất)</h3>
          </div>
          <table>
            <tbody>
              {data.top_entities.map((t) => (
                <tr key={t.entity} className="clickable" onClick={() => setFund(t.entity)}>
                  <td className="metric-name">{t.entity}</td>
                  <td className="right num muted">{t.alerts} lần</td>
                  <td className="right num">{usdCompact(t.value_usd)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </>
  );
}
