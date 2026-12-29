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

## Hosted snapshot: PASS on Azure App Service Free (F1)

- **[Open the live dashboard](https://eventline-portfolio-web-hbe7cahtdycvhuap.chilecentral-01.azurewebsites.net/)**. A static, aggregate-only snapshot (no browser-to-database connection).
- Azure Static Web Apps Free was unavailable under the subscription allowed-region policy. App Service F1 in Brazil South also hit the regional quota. The new dedicated Windows F1 plan was provisioned in Chile Central, an explicitly allowed region. Portal showed Running, Free (F1) and no Application Insights, paid Defender, extra database, VNet, or broad GitHub OAuth integration.
- The platform hosted the exact verified HTML from pinned public source commit `43b87279f88987e4783edb44fcca2188f7c05e6f`. Kudu (Entra authentication) copied the HTML only after matching SHA-256 `3e63bb72e10f84ed34794784e129ab7ad3f75c9d097f9c1e803fa6be43f6d35b` and confirmed the same hash at destination. Basic publishing authentication remains disabled.
- Independent QA fetched the public HTTPS endpoint: HTTP 200, Content-Type text/html, 23,399 bytes, byte-for-byte match and identical SHA-256. The aggregate was scanned with no credential/account identifiers, connection strings or raw record identifiers detected.
- Verified in the live HTTPS browser: reconciliation passed, Bronze 57, Silver 54, Gold 20; replay filter returned 4 of 8 runs; channel app filter returned R$18,060 rounded. Filter reset restored full snapshot. No production data, API keys, database credentials or source filenames are served.
- F1 is a free, shared, quota-limited development/test tier, not an SLA or guaranteed availability. No paid upgrade or supporting service was selected. Cost Management data can lag and is a separate check.

- [Independent release manager GO for the bounded public demo](release_manager_azure_demo.md).

**Scope limitation:** this is a 20-line synthetic live SQL smoke, not a load, SLA, production, concurrent cloud or enterprise-adoption certification. The full CLI/ODBC cloud path is not independently verified. The hosted app is a static evidence artifact, not a live query service. Free settings were verified for the dedicated SQL and F1 resources; this is not a promise about unrelated subscription services.
