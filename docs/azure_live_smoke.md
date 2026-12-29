# Azure SQL live smoke — 28 Dec 2026 (BRT)

**Result: PASS, real Azure SQL Database.** Dedicated synthetic demo only; not production validation or a business impact claim.

## Run evidence

- Provision verified: Azure SQL Database Free, General Purpose serverless Gen5, max 2 vCores, 32 GB data, 100,000 free monthly vCore seconds, locally redundant backup, zone redundancy disabled, overage billing disabled, AutoPause at exhaustion.
- Authentication Microsoft Entra only. Temporary exact client IP rules removed after SQL verification; broad Azure service exception disabled. No employer/customer data or credentials used.
- Portal Query Editor installation initially failed on a cross-column inline `CHECK`. Changed to named table-level constraint and reran after read-only verification showed no user tables/business data. Corrected installation returned `SCHEMA INSTALLED`.
- Actual Bronze/Silver/Gold procedures ingested four staged synthetic batches; four content-identical replays were skipped.
- Live `04_verify.sql` output: **PASS: Azure and SQLite fixture reconcile**.

| Aggregate | Actual Azure result |
|---|---:|
| Raw deliveries | 57 |
| Silver versions | 54 |
| Current order lines | 20 |
| Quarantined deliveries | 2 |
| Mart groups | 13 |
| Committed batches | 4 |
| Duplicate deliveries | 1 |
| Stale versions | 1 |
| Distinct orders | 13 |
| Booked revenue, integer centavos | 2,908,782 |
| Delivered lines | 13 |
| Canceled lines | 1 |
| Replays skipped | 4 |
| Reconciliation issues | 0 |

The verifier compares all state, including raw-byte hash reconstruction and source/registry/version lineage, current facts, marts and run dispositions against a locally generated independent reference.

- [Actual aggregate-only Query Editor export](azure_evidence/azure_actual.csv)
- [Release receipt with SHA-256](azure_evidence/azure-receipt.json)
- [Dashboard rendered from actual validated Azure export](../cloud/site/index.html)
- [Reproducible portal smoke workflow](../cloud/portal/README.md)

The exported aggregate was strictly validated against the independent SQLite expected structure and values; the dashboard was generated from the **actual** exported Azure data. No Azure connection or auth data is embedded in the public HTML.

**Scope limitation:** this is a 20-line synthetic live SQL smoke, not a load, SLA, production, concurrent cloud or enterprise-adoption certification. The full CLI/ODBC cloud path is not independently verified. Hosted HTTPS, if released, is a separate gate. Free limits were validated for the SQL resource; this is not a promise about other subscription services.
