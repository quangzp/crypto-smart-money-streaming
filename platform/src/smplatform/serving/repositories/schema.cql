
CREATE TABLE IF NOT EXISTS smart_money.metric_points (
    metric   text,
    entity   text,
    interval text,
    bucket   text,
    ts       timestamp,
    value    double,
    PRIMARY KEY ((metric, entity, interval, bucket), ts)
) WITH CLUSTERING ORDER BY (ts DESC)
  AND compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'DAYS', 'compaction_window_size': 7};

CREATE TABLE IF NOT EXISTS smart_money.metric_entities (
    metric text,
    entity text,
    PRIMARY KEY (metric, entity)
);

CREATE TABLE IF NOT EXISTS smart_money.alerts (
    day          date,
    ts           timestamp,
    tx_hash      text,
    log_index    int,
    "token"        text,
    from_address text,
    from_entity  text,
    to_address   text,
    to_entity    text,
    amount       double,
    value_usd    double,
    severity     text,
    PRIMARY KEY ((day), ts, tx_hash, log_index)
) WITH CLUSTERING ORDER BY (ts DESC, tx_hash ASC, log_index ASC);

-- Lambda (tasks/fault-tolerance-plan.md D1): `alerts` chỉ do luồng Real-time ghi (provisional);
-- `alerts_final` chỉ do luồng Batching ghi (smbatch.gold.finalize): final | retracted.
-- Tách bảng ⇒ stream ghi lại `alerts` bao nhiêu lần cũng không hạ cấp được bản đã chốt.
-- Serving đọc cả hai, ưu tiên `alerts_final` theo (tx_hash, log_index).
CREATE TABLE IF NOT EXISTS smart_money.alerts_final (
    day                  date,
    ts                   timestamp,
    tx_hash              text,
    log_index            int,
    "token"              text,
    from_address         text,
    from_entity          text,
    to_address           text,
    to_entity            text,
    amount               double,
    value_usd            double,
    severity             text,
    signal_state         text,
    retract_reason       text,
    detection_rule       text,
    provisional_severity text,
    run_id               text,
    finalized_at         timestamp,
    PRIMARY KEY ((day), ts, tx_hash, log_index)
) WITH CLUSTERING ORDER BY (ts DESC, tx_hash ASC, log_index ASC);

-- Dấu commit của luồng Batching: dữ liệu tới `through_ts` đã chốt trong `alerts_final`.
-- Ghi SAU CÙNG mỗi lượt finalize ⇒ chết giữa chừng thì mốc không tiến.
CREATE TABLE IF NOT EXISTS smart_money.finalization_watermark (
    stream     text PRIMARY KEY,
    through_ts timestamp,
    run_id     text,
    updated_at timestamp
);

CREATE TABLE IF NOT EXISTS smart_money.entity_dump_totals (
    entity    text PRIMARY KEY,
    alerts    bigint,
    value_usd double,
    updated_at timestamp
);

CREATE TABLE IF NOT EXISTS smart_money.wallet_transfers (
    address             text,
    month               text,
    ts                  timestamp,
    tx_hash             text,
    log_index           int,
    direction           text,
    counterparty        text,
    counterparty_entity text,
    counterparty_type   text,
    "token"               text,
    amount              double,
    value_usd           double,
    PRIMARY KEY ((address, month), ts, tx_hash, log_index)
) WITH CLUSTERING ORDER BY (ts DESC, tx_hash ASC, log_index ASC)
  AND default_time_to_live = 7776000; -- 90 ngày (hot)

CREATE TABLE IF NOT EXISTS smart_money.wallet_profile (
    address     text PRIMARY KEY,
    entity_name text,
    entity_type text,
    first_seen  timestamp,
    last_seen   timestamp,
    tx_count    bigint,
    in_amount   map<text, double>,
    out_amount  map<text, double>,
    in_usd      double,
    out_usd     double,
    updated_at  timestamp
);

CREATE TABLE IF NOT EXISTS smart_money.wallet_daily (
    address text,
    day     date,
    in_usd  double,
    out_usd double,
    in_eth  double,
    out_eth double,
    PRIMARY KEY (address, day)
) WITH CLUSTERING ORDER BY (day DESC);

CREATE TABLE IF NOT EXISTS smart_money.wallet_counterparties (
    address      text,
    rank         int,
    counterparty text,
    entity_name  text,
    entity_type  text,
    tx_count     bigint,
    volume_usd   double,
    PRIMARY KEY (address, rank)
);
