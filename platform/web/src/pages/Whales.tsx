import { useState } from "react";
import { useNavigate } from "react-router-dom";

import { api } from "../api";
import { EntityChip, ErrorBox, Loading } from "../components/ui";
import { compact, date, short, usdCompact } from "../format";
import { useApi } from "../useApi";

const TYPES = [
  { id: "", label: "Tất cả" },
  { id: "FUND_MM", label: "Quỹ / MM" },
  { id: "CEX", label: "Sàn" },
  { id: "UNKNOWN", label: "Chưa gắn nhãn" },
];

// Theo dõi ví cá mập: xếp hạng ví theo tổng giá trị vào + ra. Ví "chưa gắn nhãn" khối lượng lớn
// thường là cá voi cá nhân / ví OTC / ví trung gian — ứng viên để bổ sung vào danh bạ.
export default function Whales() {
  const [type, setType] = useState("");
  const nav = useNavigate();
  const { data, error, loading } = useApi(() => api.whales(type), [type], 60_000);

  return (
    <>
      <h1>Whale Watch</h1>
      <p className="muted">
        Ví có khối lượng lớn nhất (USD vào + ra) trong giao dịch với các ví đang theo dõi. Ví chưa gắn nhãn khối lượng
        lớn là cá voi cá nhân, ví OTC hoặc ví trung gian (xem phân tích dump nhiều bước).
      </p>
      <div className="toolbar">
        <div className="seg">
          {TYPES.map((t) => (
            <button key={t.id} className={type === t.id ? "on" : ""} onClick={() => setType(t.id)}>
              {t.label}
            </button>
          ))}
        </div>
      </div>
      {error && <ErrorBox message={error} />}
      {loading && !data && <Loading />}
      {data && (
        <div className="panel">
          <table>
            <thead>
              <tr>
                <th className="rank">#</th>
                <th>Ví</th>
                <th>Loại</th>
                <th className="right">Tổng khối lượng</th>
                <th className="right">Ròng (USD)</th>
                <th className="right">ETH vào / ra</th>
                <th className="right">Hoạt động</th>
              </tr>
            </thead>
            <tbody>
              {data.map((w, i) => (
                <tr key={w.address} className="clickable" onClick={() => nav(`/wallet/${w.address}`)}>
                  <td className="rank num">{i + 1}</td>
                  <td>
                    <div className="metric-name">{w.source_tag || w.entity_name || "Ví chưa gắn nhãn"}</div>
                    <div className="addr muted">{short(w.address)}</div>
                  </td>
                  <td>
                    <EntityChip type={w.entity_type} />
                  </td>
                  <td className="right num">{usdCompact(w.in_usd + w.out_usd)}</td>
                  <td className={`right num ${w.net_usd >= 0 ? "up" : "down"}`}>{usdCompact(w.net_usd)}</td>
                  <td className="right num muted">
                    {compact(w.in_amount.ETH ?? 0, 1)} / {compact(w.out_amount.ETH ?? 0, 1)}
                  </td>
                  <td className="right muted" style={{ fontSize: 12.5 }}>
                    {date(w.first_seen)} → {date(w.last_seen)}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </>
  );
}
