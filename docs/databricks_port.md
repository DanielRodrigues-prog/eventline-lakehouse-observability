# Optional Spark / Databricks port

The tested implementation is an offline Python + SQLite reference. Optional
Parquet snapshots were exported/read back locally using PyArrow. **This repo
does not claim that Spark, Delta Lake, Azure, Fabric or a Databricks workspace
was provisioned or tested.** The purpose of this guide is to make the engineering
mapping explicit and give a reviewer a credible migration path.

## Interoperability demonstrated locally

```sh
python -m pip install '.[parquet]'
lakehouse export-parquet --db workspace/lakehouse.sqlite --out workspace/parquet
```

The output contains separate bronze, silver, gold and observability directories.
One Parquet file per relation carries typed columns (integer cents, binary raw
payloads, UTF-8 strings). These are immutable point-in-time exports, not a
transactional Delta log. Do not present them as a Delta table.

## Azure Databricks conceptual mapping

| Reference lab | Production candidate |
|---|---|
| Content SHA + serialized manifest | Immutable ADLS/Unity Catalog landing area, streaming file discovery/checkpoint, idempotent manifest |
| Python versioned contracts | Explicit Spark StructType + expectation rules; rejected rows in Delta quarantine |
| Immutable bronze bytes | Delta append preserving raw payload and source metadata |
| silver_version history | Delta unique logical key (line_id, source_version), prevalidate key conflicts before MERGE |
| silver_current | Delta MERGE by line_id, only when candidate.source_version > target.source_version |
| Old/new group refresh | Changed-key set with old/new dimension keys; recompute impacted partitions |
| pipeline_run / lineage view | Structured run metrics, job logs, Unity Catalog lineage, data-quality alerts |

`examples/databricks_reference.sql` illustrates current-state selection and
version-gated MERGE for an already validated **silver batch**. It deliberately
does not implement raw ingestion, grants, cluster setup or external data
transfer. Adapt catalog/schema/paths to the owner's environment.

### Critical difference: transactions

SQLite commits all tables in one ACID transaction. Multiple independent Delta
MERGEs are not a general cross-table transaction, so an industrial port requires
repeatable stage checkpoints and committed run IDs. Stage writes must be
idempotent, manifests marked COMPLETE only after reconciliation, and serving
views must pin a complete snapshot or run version. A reader should never see
a partially published mart as final. A cluster job retry does not replace
this design.

Do not partition blindly by high-cardinality line/customer IDs. Measure
data volume and skew; tune file size, partitioning/clustering and compaction
to workload. Replace sequential local tests with Spark/Delta integration
tests for duplicate and correction scenarios; verify restart behavior and
reference-vs-cloud reconciliation on identical inputs.

### Reviewable next steps (not implemented)

1. Provision a sandbox catalog and volumes with least privilege; install
   compatible runtime, not arbitrary unpinned libraries.
2. Land the generated synthetic JSONL only; register the contract.
3. Build Delta bronze, quarantine, version history and current facts.
4. Run the same acceptance tests: replay, out-of-order full-state, equal-key
   conflicts, old/new mart movement, failed stage retry.
5. Compare all relation counts, monetary cent totals and per-group results to
   the tested local engine. Monitor late arrival and quarantine drift.
