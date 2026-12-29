-- Query against workspace/lakehouse.sqlite after the demo.
-- All amounts in integer cents, not floating-point money.

-- 1. Platform health: raw delivery accounting must reconcile to 0.
SELECT
    COUNT(*) AS raw_rows,
    SUM(disposition = 'applied') AS applied,
    SUM(disposition = 'stale') AS stale,
    SUM(disposition = 'duplicate') AS duplicates,
    SUM(disposition = 'quarantined') AS quarantined,
    COUNT(*) - SUM(disposition IN ('applied','stale','duplicate','quarantined')) AS accounting_gap
FROM bronze_delivery;

-- 2. Business performance: distinct order count obtained from the fact grain.
-- Never sum per-group distinct order counts if an order can span groups.
SELECT
    channel,
    COUNT(DISTINCT order_id) AS distinct_orders,
    COUNT(*) AS current_lines,
    ROUND(100.0 * SUM(status = 'cancelled') / NULLIF(COUNT(*),0), 2) AS cancel_pct,
    SUM(booked_revenue_cents) AS booked_revenue_cents
FROM fact_order_line
GROUP BY channel
ORDER BY booked_revenue_cents DESC;

-- 3. Product dimension enriches operational metrics.
SELECT
    p.category, f.region, COUNT(*) AS lines,
    SUM(f.booked_revenue_cents) AS booked_revenue_cents,
    SUM(f.status = 'delivered') AS delivered_lines
FROM fact_order_line f JOIN dim_product p USING(product_id)
GROUP BY p.category, f.region
ORDER BY booked_revenue_cents DESC
LIMIT 10;

-- 4. Watermark and quarantine drift across committed batches.
SELECT
    batch_name,status,read_rows,inserted_versions,
    exact_duplicates+semantic_duplicates AS duplicates,
    stale_versions,late_arrivals,quarantined,
    ROUND(100.0 * quarantined / NULLIF(read_rows,0),2) AS quarantine_pct,
    max_event_time,mart_groups_rebuilt,duration_ms
FROM pipeline_run
ORDER BY run_id;

-- 5. Trace one corrected line to its source file, byte hash and source row.
SELECT line_id,source_version,status,event_id,batch_name,sha256,line_number
FROM v_lineage
WHERE source_version=5
ORDER BY line_id
LIMIT 10;

-- 6. Late/stale history for audit; current snapshot not affected.
SELECT v.line_id,v.source_version,c.source_version AS current_version,
       v.event_time,b.batch_id,b.line_number
FROM silver_version v
JOIN silver_current c USING(line_id)
JOIN bronze_delivery b USING(bronze_id)
WHERE c.source_version>v.source_version AND b.disposition='stale'
ORDER BY v.line_id
LIMIT 10;
