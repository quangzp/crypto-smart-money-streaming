// Xuất số liệu Prometheus ra CSV + bảng tóm tắt cho báo cáo.
// Cần: kubectl -n monitoring port-forward svc/kube-prometheus-stack-prometheus 33090:9090
// Dùng: node scripts/export-metrics.mjs <thư mục ra> <bắt đầu ISO> [kết thúc ISO] [step giây]
import { mkdirSync, writeFileSync } from "node:fs";
const [out, from, to = new Date().toISOString(), step = "30"] = process.argv.slice(2);
if (!out || !from) { console.error("thiếu tham số: <thư mục ra> <bắt đầu ISO>"); process.exit(1); }
const base = process.env.PROM ?? "http://127.0.0.1:33090";
const start = Date.parse(from) / 1000, end = Math.floor(Date.parse(to) / 1000), dur = Math.round(end - start) + "s";
const NS = 'namespace="smart-money"';
const API = 'route!="/api/v1/health"'; // bỏ probe của Kubernetes
const series = {
  poller_records_per_s: "sum by (result) (rate(poller_records_total[2m]))",
  kafka_messages_per_s: 'sum by (topic) (rate(kafka_topic_partition_current_offset{topic!~"__.*"}[2m]))',
  spark_rows_per_s: "sum by (query) (stream_processed_rows_per_second)",
  spark_input_rows_per_s: "sum by (query) (rate(stream_input_rows_total[2m]))",
  spark_kafka_lag: "max by (query) (stream_kafka_lag_offsets)",
  spark_batch_p50_s: "histogram_quantile(0.5, sum by (le, query) (rate(stream_batch_duration_seconds_bucket[5m])))",
  spark_batch_p95_s: "histogram_quantile(0.95, sum by (le, query) (rate(stream_batch_duration_seconds_bucket[5m])))",
  api_p95_s: `histogram_quantile(0.95, sum by (le) (rate(api_request_seconds_bucket{${API}}[5m])))`,
  node_cpu_pct: '100 * (1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[2m])))',
  node_ram_pct: "100 * (1 - sum by (instance) (node_memory_MemAvailable_bytes) / sum by (instance) (node_memory_MemTotal_bytes))",
  pod_cpu_cores: `sum by (pod) (rate(container_cpu_usage_seconds_total{${NS},container!=""}[2m]))`,
  pod_ram_mib: `sum by (pod) (container_memory_working_set_bytes{${NS},container!=""}) / 1048576`,
};
const totals = {
  "Giao dịch mới vào Silver": `sum(increase(pipeline_new_transactions_total[${dur}]))`,
  "Cảnh báo ghi ra": `sum(increase(pipeline_alerts_total[${dur}]))`,
  "Lỗi lô Silver/Gold": `sum(increase(pipeline_batch_errors_total[${dur}]))`,
  "Lô Silver/Gold p50 (s)": `histogram_quantile(0.5, sum by (le) (increase(pipeline_silver_gold_batch_seconds_bucket[${dur}])))`,
  "Lô Silver/Gold p95 (s)": `histogram_quantile(0.95, sum by (le) (increase(pipeline_silver_gold_batch_seconds_bucket[${dur}])))`,
  "Lô Spark p50 (s)": `histogram_quantile(0.5, sum by (le, query) (increase(stream_batch_duration_seconds_bucket[${dur}])))`,
  "Lô Spark p95 (s)": `histogram_quantile(0.95, sum by (le, query) (increase(stream_batch_duration_seconds_bucket[${dur}])))`,
  "Số lô Spark": `sum by (query) (increase(stream_batch_duration_seconds_count[${dur}]))`,
  "Dòng Spark đã đọc": `sum by (query) (increase(stream_input_rows_total[${dur}]))`,
  "Tốc độ Spark cao nhất (dòng/s)": `max by (query) (max_over_time(stream_processed_rows_per_second[${dur}]))`,
  "Lag Kafka cao nhất (Spark)": `max by (query) (max_over_time(stream_kafka_lag_offsets[${dur}]))`,
  "API p50 (s)": `histogram_quantile(0.5, sum by (le) (increase(api_request_seconds_bucket{${API}}[${dur}])))`,
  "API p95 (s)": `histogram_quantile(0.95, sum by (le) (increase(api_request_seconds_bucket{${API}}[${dur}])))`,
  "Số request API": `sum(increase(api_request_seconds_count{${API}}[${dur}]))`,
  "Số broker Kafka": "max(kafka_brokers)",
  "Partition thiếu ISR": "sum(kafka_topic_partition_under_replicated_partition)",
  "Target Prometheus UP": "count(up == 1)",
};
const get = async (path, params) => {
  const r = await (await fetch(`${base}/api/v1/${path}?${new URLSearchParams(params)}`)).json();
  if (r.status !== "success") throw new Error(`${params.query}: ${r.error}`);
  return r.data.result;
};
const label = (m) => Object.values(m).join("/") || "tổng";
mkdirSync(out, { recursive: true });
let md = `| Chỉ số | Nhãn | Giá trị |\n|---|---|---|\n`;
for (const [name, query] of Object.entries(totals)) {
  const res = await get("query", { query, time: end });
  if (!res.length) md += `| ${name} | – | không có mẫu |\n`;
  for (const s of res) md += `| ${name} | ${label(s.metric)} | ${Number.isNaN(+s.value[1]) ? "không có mẫu" : +(+s.value[1]).toFixed(3)} |\n`;
}
md += `\n| Chuỗi | Nhãn | Trung bình | Cao nhất |\n|---|---|---|---|\n`;
for (const [name, query] of Object.entries(series)) {
  const res = await get("query_range", { query, start, end, step });
  let csv = "time,label,value\n";
  for (const s of res) {
    const v = s.values.filter(([, x]) => Number.isFinite(+x));
    for (const [t, x] of v) csv += `${new Date(t * 1000).toISOString()},"${label(s.metric)}",${x}\n`;
    if (v.length) md += `| ${name} | ${label(s.metric)} | ${(v.reduce((a, [, x]) => a + +x, 0) / v.length).toFixed(2)} | ${v.reduce((a, [, x]) => Math.max(a, +x), -Infinity).toFixed(2)} |\n`;
  }
  writeFileSync(`${out}/${name}.csv`, csv);
}
writeFileSync(`${out}/summary.md`, `# Số liệu ${from} → ${to}\n\n${md}`);
console.log(md);
