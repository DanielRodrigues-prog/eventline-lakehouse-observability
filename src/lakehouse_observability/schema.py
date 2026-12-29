"""Database layout. SQL is kept as code so packaged and source executions agree."""
DDL = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS pipeline_run (
    run_id INTEGER PRIMARY KEY,
    batch_name TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('ok','warning','skipped','failed')),
    read_rows INTEGER NOT NULL DEFAULT 0,
    inserted_versions INTEGER NOT NULL DEFAULT 0,
    updated_lines INTEGER NOT NULL DEFAULT 0,
    exact_duplicates INTEGER NOT NULL DEFAULT 0,
    semantic_duplicates INTEGER NOT NULL DEFAULT 0,
    stale_versions INTEGER NOT NULL DEFAULT 0,
    late_arrivals INTEGER NOT NULL DEFAULT 0,
    quarantined INTEGER NOT NULL DEFAULT 0,
    mart_groups_rebuilt INTEGER NOT NULL DEFAULT 0,
    max_event_time TEXT,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    note TEXT
);
CREATE TABLE IF NOT EXISTS batch_manifest (
    batch_id INTEGER PRIMARY KEY,
    sha256 TEXT NOT NULL UNIQUE,
    batch_name TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    processed_at TEXT NOT NULL,
    run_id INTEGER NOT NULL REFERENCES pipeline_run(run_id)
);
CREATE TABLE IF NOT EXISTS bronze_delivery (
    bronze_id INTEGER PRIMARY KEY,
    batch_id INTEGER NOT NULL REFERENCES batch_manifest(batch_id),
    line_number INTEGER NOT NULL,
    raw_json TEXT NOT NULL,
    raw_bytes BLOB NOT NULL,
    disposition TEXT NOT NULL CHECK(disposition IN ('applied','stale','duplicate','quarantined')),
    event_id TEXT,
    UNIQUE(batch_id,line_number)
);
CREATE TABLE IF NOT EXISTS quarantine (
    bronze_id INTEGER PRIMARY KEY REFERENCES bronze_delivery(bronze_id),
    reasons_json TEXT NOT NULL,
    detected_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS event_registry (
    event_id TEXT PRIMARY KEY,
    payload_hash TEXT NOT NULL,
    bronze_id INTEGER NOT NULL REFERENCES bronze_delivery(bronze_id)
);
CREATE TABLE IF NOT EXISTS silver_version (
    line_id TEXT NOT NULL,
    source_version INTEGER NOT NULL,
    payload_hash TEXT NOT NULL,
    event_id TEXT NOT NULL UNIQUE,
    bronze_id INTEGER NOT NULL REFERENCES bronze_delivery(bronze_id),
    order_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    event_time TEXT NOT NULL,
    order_created_at TEXT NOT NULL,
    channel TEXT NOT NULL,
    region TEXT NOT NULL,
    status TEXT NOT NULL,
    quantity INTEGER NOT NULL CHECK(quantity>0),
    unit_price_cents INTEGER NOT NULL CHECK(unit_price_cents>0),
    discount_cents INTEGER NOT NULL CHECK(discount_cents>=0),
    PRIMARY KEY(line_id,source_version)
);
CREATE TABLE IF NOT EXISTS silver_current (
    line_id TEXT PRIMARY KEY,
    source_version INTEGER NOT NULL,
    FOREIGN KEY(line_id,source_version) REFERENCES silver_version(line_id,source_version)
);
CREATE TABLE IF NOT EXISTS dim_product (
    product_id TEXT PRIMARY KEY,
    category TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_channel (channel TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS dim_region (region TEXT PRIMARY KEY, region_name TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS dim_date (date_key TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS fact_order_line (
    line_id TEXT PRIMARY KEY,
    source_version INTEGER NOT NULL,
    order_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    product_id TEXT NOT NULL REFERENCES dim_product(product_id),
    date_key TEXT NOT NULL REFERENCES dim_date(date_key),
    channel TEXT NOT NULL REFERENCES dim_channel(channel),
    region TEXT NOT NULL REFERENCES dim_region(region),
    status TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    gross_cents INTEGER NOT NULL,
    discount_cents INTEGER NOT NULL,
    booked_revenue_cents INTEGER NOT NULL,
    FOREIGN KEY(line_id,source_version) REFERENCES silver_version(line_id,source_version)
);
CREATE INDEX IF NOT EXISTS fact_mart_group ON fact_order_line(date_key,channel,region);
CREATE INDEX IF NOT EXISTS bronze_disposition ON bronze_delivery(disposition);
CREATE TABLE IF NOT EXISTS mart_daily_channel_region (
    date_key TEXT NOT NULL REFERENCES dim_date(date_key),
    channel TEXT NOT NULL REFERENCES dim_channel(channel),
    region TEXT NOT NULL REFERENCES dim_region(region),
    line_count INTEGER NOT NULL,
    distinct_orders INTEGER NOT NULL,
    booked_lines INTEGER NOT NULL,
    fulfilled_lines INTEGER NOT NULL,
    cancelled_lines INTEGER NOT NULL,
    booked_units INTEGER NOT NULL,
    booked_revenue_cents INTEGER NOT NULL,
    PRIMARY KEY(date_key,channel,region)
);
CREATE VIEW IF NOT EXISTS v_silver_current AS
SELECT v.* FROM silver_current c JOIN silver_version v
ON c.line_id=v.line_id AND c.source_version=v.source_version;
CREATE VIEW IF NOT EXISTS v_lineage AS
SELECT f.line_id,f.source_version,f.status,f.booked_revenue_cents,
       v.event_id,b.line_number,m.batch_name,m.sha256
FROM fact_order_line f JOIN silver_version v
ON f.line_id=v.line_id AND f.source_version=v.source_version
JOIN bronze_delivery b ON v.bronze_id=b.bronze_id
JOIN batch_manifest m ON b.batch_id=m.batch_id;
"""
GOLD_GROUP_QUERY = """
SELECT date_key,channel,region,COUNT(*) AS line_count,COUNT(DISTINCT order_id) AS distinct_orders,
SUM(CASE WHEN status IN ('paid','shipped','delivered') THEN 1 ELSE 0 END) AS booked_lines,
SUM(CASE WHEN status='delivered' THEN 1 ELSE 0 END) AS fulfilled_lines,
SUM(CASE WHEN status='cancelled' THEN 1 ELSE 0 END) AS cancelled_lines,
SUM(CASE WHEN status IN ('paid','shipped','delivered') THEN quantity ELSE 0 END) AS booked_units,
SUM(booked_revenue_cents) AS booked_revenue_cents
FROM fact_order_line
{where}
GROUP BY date_key,channel,region
"""
