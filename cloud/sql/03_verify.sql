-- An independent reconciliation surfaces errors as result rows; empty = passed.
CREATE OR ALTER PROCEDURE obs.verify_warehouse
AS
BEGIN
 SET NOCOUNT ON;
 DECLARE @issues table(problem varchar(100));
 IF EXISTS(SELECT line_id,MAX(source_version) AS source_version FROM silver.version_history GROUP BY line_id
   EXCEPT SELECT line_id,source_version FROM silver.current_version) INSERT @issues VALUES('Silver current is not max version');
 IF EXISTS(SELECT * FROM gold.v_expected_fact EXCEPT SELECT * FROM gold.fact_order_line)
   OR EXISTS(SELECT * FROM gold.fact_order_line EXCEPT SELECT * FROM gold.v_expected_fact) INSERT @issues VALUES('Gold fact does not match silver current');
 IF EXISTS(SELECT * FROM gold.v_expected_mart EXCEPT SELECT * FROM gold.mart_daily_channel_region)
   OR EXISTS(SELECT * FROM gold.mart_daily_channel_region EXCEPT SELECT * FROM gold.v_expected_mart) INSERT @issues VALUES('Gold mart does not reconcile');
 IF EXISTS(SELECT 1 FROM bronze.delivery d LEFT JOIN bronze.quarantine q ON d.bronze_id=q.bronze_id
   WHERE (d.disposition='quarantined' AND q.bronze_id IS NULL) OR (d.disposition<>'quarantined' AND q.bronze_id IS NOT NULL))
   INSERT @issues VALUES('Quarantine disposition mismatch');
 IF EXISTS(SELECT 1 FROM obs.batch_manifest m JOIN obs.pipeline_run r ON m.run_id=r.run_id
   LEFT JOIN bronze.delivery b ON m.batch_id=b.batch_id GROUP BY m.batch_id,r.read_rows,r.inserted_versions,r.exact_duplicates,
      r.semantic_duplicates,r.quarantined,r.stale_versions
   HAVING COUNT(b.bronze_id)<>r.read_rows OR r.read_rows<>r.inserted_versions+r.exact_duplicates+r.semantic_duplicates+r.quarantined
     OR SUM(CASE WHEN b.disposition='stale' THEN 1 ELSE 0 END)<>r.stale_versions
     OR SUM(CASE WHEN b.disposition='quarantined' THEN 1 ELSE 0 END)<>r.quarantined
     OR SUM(CASE WHEN b.disposition='duplicate' THEN 1 ELSE 0 END)<>r.exact_duplicates+r.semantic_duplicates
     OR SUM(CASE WHEN b.disposition IN ('applied','stale') THEN 1 ELSE 0 END)<>r.inserted_versions)
   INSERT @issues VALUES('Batch accounting mismatch');
 IF EXISTS(SELECT v.line_id FROM silver.version_history v JOIN bronze.delivery b ON v.bronze_id=b.bronze_id
   WHERE b.disposition NOT IN ('applied','stale') OR v.event_id<>b.event_id COLLATE Latin1_General_100_BIN2) INSERT @issues VALUES('Silver source mismatch');
 IF EXISTS(SELECT line_id FROM gold.fact_order_line EXCEPT SELECT line_id FROM obs.v_lineage) INSERT @issues VALUES('Lineage missing');
 SELECT problem FROM @issues;
END;
GO
