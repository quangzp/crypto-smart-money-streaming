import { useState } from "react";
import { useParams } from "react-router-dom";

import { api } from "../api/client";
import MetricChart from "../components/MetricChart";
import { Change, ErrorBox, Loading } from "../components/ui";
import { metricValue } from "../lib/format";
import { useApi } from "../hooks/useApi";

const RANGES = ["7d", "30d", "90d", "1y", "all"];

export default function MetricPage() {
  const { id = "exchange_netflow" } = useParams();
  const [entity, setEntity] = useState("all");
  const [interval, setInterval] = useState("1d");
  const [range, setRange] = useState("90d");
  const [price, setPrice] = useState(true);
  const { data, error, loading } = useApi(
    () => api.metric(id, { entity, interval, range, price }),
    [id, entity, interval, range, price],
  );

  const pts = data?.points ?? [];
  const last = pts.length ? pts[pts.length - 1][1] : null;
  const prev = pts.length > 1 ? pts[pts.length - 2][1] : null;
  const change = last !== null && prev ? ((last - prev) / Math.abs(prev)) * 100 : null;

  return (
    <>
      <h1>{data?.metric.name ?? id}</h1>
      <p className="muted" style={{ maxWidth: 860, margin: "4px 0 0" }}>
        {data?.metric.description}
      </p>
      {data?.relative && (
        <p className="note">
          Reserve đang ở chế độ <b>tương đối</b>: cộng dồn netflow từ 0 tại thời điểm bắt đầu theo dõi, vì chưa có số dư
          nền của ví sàn (<code>config/exchange_baseline.yaml</code>). Xu hướng đúng, mức tuyệt đối thì không.
        </p>
      )}

      <div className="toolbar">
        {data && data.entities.length > 1 && (
          <select className="control" value={entity} onChange={(e) => setEntity(e.target.value)}>
            {data.entities.map((e) => (
              <option key={e} value={e}>
                {e === "all" ? "All (tổng)" : e}
              </option>
            ))}
          </select>
        )}
        <div className="seg">
          {["1h", "1d"].map((i) => (
            <button key={i} className={interval === i ? "on" : ""} onClick={() => setInterval(i)}>
              {i === "1h" ? "Hour" : "Day"}
            </button>
          ))}
        </div>
        <div className="seg">
          {RANGES.map((r) => (
            <button key={r} className={range === r ? "on" : ""} onClick={() => setRange(r)}>
              {r.toUpperCase()}
            </button>
          ))}
        </div>
        {id !== "price" && (
          <label className="check">
            <input type="checkbox" checked={price} onChange={(e) => setPrice(e.target.checked)} /> Giá ETH
          </label>
        )}
      </div>

      <div className="panel">
        <div className="panel-pad" style={{ paddingBottom: 0 }}>
          <div className="kpis">
            <div className="stat">
              <span className="stat-label">Giá trị mới nhất ({interval === "1d" ? "ngày" : "giờ"})</span>
              <span className="stat-value num">
                {data ? metricValue(last, data.metric.unit) : "…"} {data?.metric.unit === "ETH" ? "ETH" : ""}
              </span>
            </div>
            <div className="stat">
              <span className="stat-label">So với kỳ trước</span>
              <span className="stat-value">
                <Change value={change} />
              </span>
            </div>
            <div className="stat">
              <span className="stat-label">Số điểm</span>
              <span className="stat-value num">{pts.length}</span>
            </div>
          </div>
        </div>
        <div className="chart-box">
          {error && <ErrorBox message={error} />}
          {loading && !data && <Loading />}
          {data && (
            <MetricChart
              points={data.points}
              price={data.price}
              kind={data.metric.chart}
              unit={data.metric.unit}
              name={entity === "all" ? data.metric.name : `${data.metric.name} — ${entity}`}
            />
          )}
        </div>
      </div>
    </>
  );
}
