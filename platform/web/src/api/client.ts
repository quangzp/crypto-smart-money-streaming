
export type Status = "bullish" | "neutral" | "bearish";
export type Point = [number, number];

export interface MetricDef {
  id: string;
  name: string;
  category: "exchange_flows" | "smart_money" | "market";
  unit: string;
  chart: "bar" | "line";
  agg: "sum" | "last" | "mean";
  description: string;
  source: "onchain" | "market";
  entity_kind: "exchange" | "fund" | null;
  featured: "onchain" | "futures" | null;
}

export interface MetricRow extends MetricDef {
  entity: string;
  value: number | null;
  change_24h_pct: number | null;
  spark_7d: number[];
  status: Status;
  status_reason: string;
  relative?: boolean;
}

export interface Summary {
  as_of: number;
  featured: Record<"onchain" | "futures", MetricRow[]>;
  metrics: MetricRow[];
}

export interface Overview {
  name: string;
  price_usd: number | null;
  change_24h_pct: number | null;
  change_7d_pct: number | null;
  market_cap_usd: number | null;
  volume_24h_usd: number | null;
  circulating_supply: number | null;
  source: string;
  data_as_of: number;
}

export interface MetricChart {
  metric: MetricDef;
  entity: string;
  interval: string;
  range: string;
  points: Point[];
  price?: Point[];
  entities: string[];
  relative: boolean;
}

export interface ExchangeRow {
  entity: string;
  wallets: number;
  reserve: number | null;
  reserve_change_7d: number | null;
  netflow_24h: number | null;
  inflow_24h: number | null;
  outflow_24h: number | null;
}

export interface Exchanges {
  as_of: number;
  reserve_relative: boolean;
  rows: ExchangeRow[];
  netflow_by_day: { days: number[]; series: Record<string, number[]> };
}

export interface Alert {
  ts: number;
  tx_hash: string;
  log_index: number;
  token: string;
  from_address: string;
  from_entity: string;
  to_address: string;
  to_entity: string;
  amount: number;
  value_usd: number;
  severity: "HIGH" | "CRITICAL";
  // Lambda: provisional (Real-time) | final / retracted (Batching đã chốt)
  signal_state?: "provisional" | "final" | "retracted";
  retract_reason?: string | null;
}

export interface TransferLeg {
  ts: number;
  tx_hash: string;
  direction: "in" | "out";
  counterparty: string;
  counterparty_entity: string;
  counterparty_type: string;
  token: string;
  amount: number;
  value_usd: number;
}

export interface Wallet {
  label: { entity_name: string | null; entity_type: string; source_tag: string | null };
  profile: null | {
    address: string;
    entity_name: string;
    entity_type: string;
    first_seen: number;
    last_seen: number;
    tx_count: number;
    in_amount: Record<string, number>;
    out_amount: Record<string, number>;
    in_usd: number;
    out_usd: number;
    net_usd: number;
  };
  daily: { ts: number; in_usd: number; out_usd: number; in_eth: number; out_eth: number }[];
  counterparties: { address: string; entity_name: string; entity_type: string; tx_count: number; volume_usd: number }[];
  recent_transfers: TransferLeg[];
}

export interface FundRow {
  entity: string;
  wallets: number;
  active: boolean;
  inflow: number;
  outflow: number;
  netflow: number;
  to_exchange: number;
}

export interface WalletProfile {
  address: string;
  entity_name: string;
  entity_type: string;
  source_tag?: string;
  first_seen: number;
  last_seen: number;
  tx_count: number;
  in_amount: Record<string, number>;
  out_amount: Record<string, number>;
  in_usd: number;
  out_usd: number;
  net_usd: number;
}

export interface Funds {
  as_of: number;
  window: string;
  funds: string[];
  rows: FundRow[];
  netflow_by_day: { days: number[]; series: Record<string, number[]> };
  wallets: WalletProfile[];
}

export interface SearchHit {
  address: string;
  entity_name: string;
  entity_type: string;
  source_tag: string;
}

export interface Health {
  status: string;
  mode: "demo" | "cluster";
  data_source: "synthetic" | "etherscan" | "mixed";
  as_of: number;
}

async function get<T>(path: string): Promise<T> {
  const res = await fetch(path);
  if (!res.ok) throw new Error(`${res.status} ${res.statusText} — ${path}`);
  return (await res.json()) as T;
}

export const api = {
  health: () => get<Health>("/api/v1/health"),
  catalog: () => get<MetricDef[]>("/api/v1/catalog"),
  overview: () => get<Overview>("/api/v1/assets/eth/overview"),
  summary: () => get<Summary>("/api/v1/assets/eth/summary"),
  metric: (id: string, p: { entity: string; interval: string; range: string; price: boolean }) =>
    get<MetricChart>(
      `/api/v1/assets/eth/metrics/${id}?entity=${encodeURIComponent(p.entity)}&interval=${p.interval}&range=${p.range}&price=${p.price}`,
    ),
  exchanges: () => get<Exchanges>("/api/v1/assets/eth/exchanges"),
  alerts: (limit = 100) =>
    get<{
      items: Alert[];
      top_entities: { entity: string; alerts: number; value_usd: number }[];
      finalized_through?: number | null;
    }>(
    `/api/v1/alerts?limit=${limit}`,
  ),
  wallet: (address: string) => get<Wallet>(`/api/v1/wallets/${address}`),
  funds: (window: string, funds: string[]) =>
    get<Funds>(`/api/v1/assets/eth/funds?window=${window}&funds=${encodeURIComponent(funds.join(","))}`),
  whales: (type: string, limit = 100) => get<WalletProfile[]>(`/api/v1/whales?type=${type}&limit=${limit}`),
  search: (q: string) => get<SearchHit[]>(`/api/v1/search?q=${encodeURIComponent(q)}`),
};
