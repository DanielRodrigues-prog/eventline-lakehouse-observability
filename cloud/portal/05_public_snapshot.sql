-- Read-only export. Run only after live 04_verify.sql returned the exact PASS.
-- No raw payload, source filename, source hash, event/customer/order identifier,
-- tenant/database ID, lineage, or credential is selected in this result.
SET NOCOUNT ON;
SET XACT_ABORT ON;
IF DB_NAME() IN ('master','tempdb','model','msdb') THROW 51400,'Refusing a system database',1;
IF OBJECT_ID('obs.verify_warehouse','P') IS NULL THROW 51401,'Missing installed reconciliation procedure',1;

-- Pin the public export and independent reconciliation to one consistent
-- transaction, cooperating with the exact exclusive ingest lock. No write.
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;
DECLARE @lock int,@json nvarchar(max),@quality_json nvarchar(max);
DECLARE @issues TABLE(problem varchar(100));
BEGIN TRY
 BEGIN TRANSACTION;
 EXEC @lock=sys.sp_getapplock @Resource='eventline-serial-writer',@LockMode='Shared',
   @LockOwner='Transaction',@LockTimeout=10000;
 IF @lock<0 THROW 51402,'Consistent export lock unavailable',1;
 INSERT @issues EXEC obs.verify_warehouse;
 IF EXISTS(SELECT 1 FROM @issues) THROW 51403,'Live reconciliation failed; do not export',1;
 IF (SELECT COUNT(*) FROM obs.pipeline_run)<>8
    OR (SELECT COUNT(*) FROM obs.pipeline_run WHERE status='skipped')<>4
    OR (SELECT COUNT(*) FROM obs.batch_manifest)<>4
    OR (SELECT COUNT(*) FROM bronze.delivery)<>57
    OR (SELECT COUNT(*) FROM gold.fact_order_line)<>20
 THROW 51404,'Live warehouse is not the verified 20-line smoke scope',1;

 -- The fixture reasons use only contract labels; collapse arbitrary field
 -- labels and anything unknown to fixed public categories.
 ;WITH reason_keys AS (
   SELECT CASE
    WHEN p.value LIKE 'missing:%' THEN 'missing'
    WHEN p.value LIKE 'unknown:%' THEN 'unknown'
    WHEN p.value LIKE 'invalid:%' THEN 'invalid'
    WHEN p.value LIKE 'out_of_range:%' THEN 'out_of_range'
    WHEN p.value IN ('invalid_json','invalid_utf8','payload_not_object','unsupported_schema_version',
        'discount_exceeds_line_gross','event_before_order','event_id_payload_conflict',
        'source_version_payload_conflict','line_identity_conflict') THEN CONVERT(varchar(100),p.value)
    ELSE 'other_contract_reason'
   END reason
   FROM bronze.quarantine q CROSS APPLY OPENJSON(q.reasons_json) p
 ), reason_counts AS (
   SELECT reason,COUNT_BIG(*) AS n FROM reason_keys GROUP BY reason
 )
 SELECT @quality_json=N'{'+COALESCE(STRING_AGG(CAST(
    N'"'+reason+N'":'+CONVERT(nvarchar(30),n) AS nvarchar(max)),N',')
    WITHIN GROUP(ORDER BY reason),N'')+N'}'
 FROM reason_counts;

 SELECT @json=(
 SELECT
   'Synthetic Brazilian retail CDC events' AS dataset,
   'BRL' AS currency,
   'Azure SQL Database' AS backend,
   JSON_QUERY((
     SELECT
       (SELECT COUNT_BIG(*) FROM bronze.delivery) AS bronze_deliveries,
       (SELECT COUNT_BIG(*) FROM silver.version_history) AS silver_versions,
       (SELECT COUNT_BIG(*) FROM bronze.quarantine) AS quarantined,
       (SELECT COUNT_BIG(*) FROM gold.fact_order_line) AS current_lines,
       (SELECT COUNT_BIG(*) FROM gold.mart_daily_channel_region) AS mart_groups,
       (SELECT COUNT_BIG(*) FROM obs.batch_manifest) AS committed_batches,
       (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='duplicate') AS duplicates,
       (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='stale') AS stale
     FOR JSON PATH,WITHOUT_ARRAY_WRAPPER
   )) AS counts,
   JSON_QUERY((
     SELECT COUNT_BIG(DISTINCT order_id) AS distinct_orders,
       COALESCE(SUM(booked_revenue_cents),0) AS booked_revenue_cents,
       COALESCE(SUM(CAST(CASE WHEN status='delivered' THEN 1 ELSE 0 END AS bigint)),0) AS delivered_lines,
       COALESCE(SUM(CAST(CASE WHEN status='cancelled' THEN 1 ELSE 0 END AS bigint)),0) AS cancelled_lines
     FROM gold.fact_order_line
     FOR JSON PATH,WITHOUT_ARRAY_WRAPPER
   )) AS totals,
   JSON_QUERY(@quality_json) AS quality_reasons,
   JSON_QUERY((
     SELECT status,COUNT_BIG(*) AS lines
     FROM gold.fact_order_line GROUP BY status ORDER BY status
     FOR JSON PATH
   )) AS status_breakdown,
   JSON_QUERY((
     SELECT p.category,COUNT_BIG(*) AS line_count,SUM(f.booked_revenue_cents) AS booked_revenue_cents
     FROM gold.fact_order_line f JOIN gold.dim_product p ON f.product_id=p.product_id
     GROUP BY p.category ORDER BY p.category
     FOR JSON PATH
   )) AS category_breakdown,
   JSON_QUERY((
     SELECT CONCAT('Run ',ROW_NUMBER() OVER(ORDER BY run_id)) AS batch_name,status,
       read_rows,inserted_versions,updated_lines,exact_duplicates,semantic_duplicates,
       late_arrivals,stale_versions,quarantined,mart_groups_rebuilt,duration_ms
     FROM obs.pipeline_run ORDER BY run_id
     FOR JSON PATH
   )) AS runs,
   JSON_QUERY((
     SELECT date_key,channel,region,line_count,distinct_orders,booked_lines,fulfilled_lines,
       cancelled_lines,booked_units,booked_revenue_cents
     FROM gold.mart_daily_channel_region ORDER BY date_key,channel,region
     FOR JSON PATH
   )) AS mart,
   JSON_QUERY((
     SELECT CONVERT(bit,1) AS passed,JSON_QUERY(N'[]') AS issues
     FOR JSON PATH,WITHOUT_ARRAY_WRAPPER
   )) AS reconciliation
 FOR JSON PATH,WITHOUT_ARRAY_WRAPPER
 );
 COMMIT;
END TRY
BEGIN CATCH
 IF XACT_STATE()<>0 ROLLBACK;
 THROW;
END CATCH;
SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
IF @json IS NULL OR ISJSON(@json)<>1 OR DATALENGTH(@json)>131072
 THROW 51405,'Invalid or oversized aggregate export',1;

-- One result set, chunked at 800 ASCII characters so Portal cell/export
-- truncation is easy to detect. Download all rows as CSV or concatenate in order.
-- The converter checks exact total_parts, contiguous part numbers, lengths and
-- all actual values against the independent local fixture before rendering.
DECLARE @parts table(part int PRIMARY KEY,total_parts int,json_chunk nvarchar(800));
DECLARE @len int=LEN(@json),@i int=1,@n int=(LEN(@json)+799)/800;
WHILE @i<=@n
BEGIN
 INSERT @parts VALUES(@i,@n,SUBSTRING(@json,1+(@i-1)*800,800));
 SET @i+=1;
END;
SELECT part,total_parts,json_chunk FROM @parts ORDER BY part;
