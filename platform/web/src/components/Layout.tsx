import { useEffect, useRef, useState, type ReactNode } from "react";
import { NavLink, useNavigate } from "react-router-dom";

import { api, type Health, type MetricDef, type SearchHit } from "../api/client";
import { short } from "../lib/format";
import { useApi } from "../hooks/useApi";
import { EntityChip } from "./ui";

const CATEGORY: { id: MetricDef["category"]; title: string }[] = [
  { id: "exchange_flows", title: "Exchange Flows" },
  { id: "smart_money", title: "Smart Money" },
  { id: "market", title: "Market Data" },
];

function Search() {
  const [q, setQ] = useState("");
  const [hits, setHits] = useState<SearchHit[]>([]);
  const [open, setOpen] = useState(false);
  const nav = useNavigate();
  const box = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (q.trim().length < 2) return setHits([]);
    const t = window.setTimeout(() => api.search(q).then(setHits).catch(() => setHits([])), 200);
    return () => window.clearTimeout(t);
  }, [q]);

  useEffect(() => {
    const close = (e: MouseEvent) => box.current && !box.current.contains(e.target as Node) && setOpen(false);
    document.addEventListener("mousedown", close);
    return () => document.removeEventListener("mousedown", close);
  }, []);

  const go = (address: string) => {
    setOpen(false);
    setQ("");
    nav(`/wallet/${address}`);
  };

  return (
    <div className="search" ref={box}>
      <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2">
        <circle cx="11" cy="11" r="7" />
        <path d="M20 20l-3.5-3.5" />
      </svg>
      <input
        placeholder="Tra ví: địa chỉ 0x… hoặc tên (Binance, Wintermute…)"
        value={q}
        onChange={(e) => (setQ(e.target.value), setOpen(true))}
        onFocus={() => setOpen(true)}
        onKeyDown={(e) => {
          const v = q.trim().toLowerCase();
          if (e.key === "Enter" && /^0x[0-9a-f]{40}$/.test(v)) go(v);
        }}
      />
      {open && hits.length > 0 && (
        <div className="search-results">
          {hits.map((h) => (
            <button key={h.address} onClick={() => go(h.address)}>
              <EntityChip type={h.entity_type} />
              <span>{h.source_tag || h.entity_name || "Ví chưa gắn nhãn"}</span>
              <span className="spacer" />
              <span className="addr muted">{short(h.address)}</span>
            </button>
          ))}
        </div>
      )}
    </div>
  );
}

function Sidebar({ catalog }: { catalog: MetricDef[] }) {
  const cls = ({ isActive }: { isActive: boolean }) => `side-link${isActive ? " active" : ""}`;
  return (
    <aside className="sidebar">
      <div className="side-group">
        <NavLink to="/asset/eth/summary" className={cls}>
          Summary
        </NavLink>
      </div>
      {CATEGORY.map((c) => (
        <div className="side-group" key={c.id}>
          <div className="side-title">{c.title}</div>
          {catalog
            .filter((m) => m.category === c.id)
            .map((m) => (
              <NavLink key={m.id} to={`/asset/eth/metric/${m.id}`} className={cls}>
                {m.name}
              </NavLink>
            ))}
        </div>
      ))}
      <div className="side-group">
        <div className="side-title">Tools</div>
        <NavLink to="/asset/eth/funds" className={cls}>
          Funds &amp; MM
        </NavLink>
        <NavLink to="/whales" className={cls}>
          Whale Watch
        </NavLink>
        <NavLink to="/asset/eth/exchanges" className={cls}>
          Exchange Breakdown
        </NavLink>
        <NavLink to="/alerts" className={cls}>
          Whale Alerts
        </NavLink>
        <NavLink to="/wallet" className={cls}>
          Wallet Check
        </NavLink>
        <NavLink to="/lab" className={cls}>
          Lab
        </NavLink>
      </div>
    </aside>
  );
}

export default function Layout({ children }: { children: ReactNode }) {
  const { data: catalog } = useApi(api.catalog, []);
  const { data: health } = useApi<Health>(api.health, [], 60_000);
  const cls = ({ isActive }: { isActive: boolean }) => (isActive ? "active" : "");

  return (
    <div className="app">
      <header className="topbar">
        <div className="brand">
          <svg className="brand-mark" viewBox="0 0 32 32">
            <rect width="32" height="32" rx="7" fill="#171b24" />
            <path d="M16 4l-7.5 12.4L16 21l7.5-4.6z" fill="#8f86ff" />
            <path d="M16 22.6l-7.5-4.5L16 28l7.5-9.9z" fill="#5b52d6" />
          </svg>
          SmartMoney<b>Quant</b>
        </div>
        <nav className="topnav">
          <NavLink to="/asset/eth/summary" className={cls}>
            Summary
          </NavLink>
          <NavLink to="/asset/eth/funds" className={cls}>
            Funds
          </NavLink>
          <NavLink to="/asset/eth/exchanges" className={cls}>
            Exchanges
          </NavLink>
          <NavLink to="/whales" className={cls}>
            Whales
          </NavLink>
          <NavLink to="/alerts" className={cls}>
            Alerts
          </NavLink>
          <NavLink to="/wallet" className={cls}>
            Wallet Check
          </NavLink>
          <NavLink to="/lab" className={cls}>
            Lab
          </NavLink>
        </nav>
        <span className="spacer" />
        <Search />
      </header>
      <div className="assetbar">
        <span className="asset-tab active">
          <span className="dot">Ξ</span>ETH
        </span>
        <span className="asset-tab disabled" title="Phạm vi dự án: chỉ Ethereum">
          <span className="dot">₿</span>BTC
        </span>
      </div>
      <div className="body">
        <Sidebar catalog={catalog ?? []} />
        <main className="main">
          {health?.mode === "demo" && health.data_source === "synthetic" && (
            <div className="banner">
              <strong>DEMO</strong> Dữ liệu on-chain là giao dịch TỔNG HỢP do simulator sinh ra trên ví thật trong danh
              bạ; giá, funding, open interest là dữ liệu thật từ Binance.
            </div>
          )}
          {health?.mode === "demo" && health.data_source === "etherscan" && (
            <div className="banner" style={{ background: "var(--accent-soft)", borderColor: "var(--accent)", color: "var(--text)" }}>
              <strong>ETHERSCAN</strong> Dữ liệu on-chain thật crawl từ Etherscan cho các ví trong danh bạ (chế độ chạy
              local, chưa qua cluster). Độ phủ phụ thuộc danh bạ: chỉ ví có nhãn mới được theo dõi.
            </div>
          )}
          {children}
          <footer className="foot">
            SmartMoney Quant · đồ án Big Data · số liệu chỉ mang tính phân tích, không phải khuyến nghị đầu tư.
          </footer>
        </main>
      </div>
    </div>
  );
}
