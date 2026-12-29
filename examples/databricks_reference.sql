-- ILLUSTRATIVE ONLY: not executed in a Databricks workspace.
-- Run only after creating the referenced sandbox tables and validating source keys.
-- 'validated_silver_batch' has the same contract as silver_version. Reject conflicting
-- payloads before this step and register exact/semantic duplicates consistently.

CREATE OR REPLACE TEMP VIEW deduplicated_current_candidates AS
SELECT line_id, source_version, order_id, customer_id, product_id,
       event_time, order_created_at, channel, region, status,
       quantity, unit_price_cents, discount_cents
FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY line_id ORDER BY source_version DESC, event_id ASC
  ) AS candidate_rank
  FROM validated_silver_batch
)
WHERE candidate_rank = 1;

MERGE INTO sandbox_gold.order_line_current AS target
USING deduplicated_current_candidates AS candidate
ON target.line_id = candidate.line_id
WHEN MATCHED AND candidate.source_version > target.source_version THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *;

-- Before serving, run reconciliation and ensure the logical run is marked complete.
-- Missing cross-table transaction orchestration is documented in docs/databricks_port.md.
