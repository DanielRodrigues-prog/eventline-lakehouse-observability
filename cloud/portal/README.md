# Eventline Azure SQL Portal Query Editor smoke bundle

**Offline-generated implementation/fixture; Azure execution not performed by
the generator.** Use only on the *exact new dedicated Eventline demo database*
after the owner verifies Azure SQL Free offer and exhaustion AutoPause,
continued $0 cost protection, login permissions, and an approved connection.
No credentials, subscription IDs, tenant IDs, server names or database name
are included. No Azure API call, network request or resource provisioning is
performed by `build_bundle.py`. The dataset is synthetic Brazilian retail data.

This bundle mirrors the checked-in cloud SQL and Python staging contract,
rather than replacing Azure processing with local precomputed tables.
`build_bundle.py` reads the integrated source in the repository root, `../../{src,cloud}`:

1. Converts each original `GO`-separated SQL batch to its own
   `EXEC sys.sp_executesql N'…'` call. This respects the required batch
   boundaries of CREATE OR ALTER VIEW/PROCEDURE in the browser editor.
2. Generates 20 synthetic order lines (seed 42), four JSONL files, and stages
   them with the actual `cloud/azure_eventline.py::stage_rows`.
3. Encodes retained raw bytes in SQL hex literals, escapes all typed string
   values, and checks the temp table bytes+SHA-256 before execution. The
   installed `obs.ingest_batch` does the actual Azure Silver/Gold CDC work.
4. Replays exactly the same staged payloads. Checks each run against a fresh
   local SQLite reference. Every replay must be skipped by the Azure manifest.
5. Runs the installed Azure reconciliation procedure and checks all counts,
   totals, mart rows, run metrics, current facts, registry hashes/lineage,
   accepted version hashes/lineage, quarantine reasons and reconstructed
   manifest raw-byte SHA-256 against the local reference.

## Resuming after a partial schema installation

If the first installation failed before loading any batches, **do not
DROP, reset, recreate, or delete the database or tables**. Run
`00_resume_diagnostic.sql` first in the same dedicated database. It only
counts known Eventline tables and reports object presence. Review all rows:
business tables (including run audit and date dimension) must be absent or
empty; catalog tables may be absent or partially seeded. If the Silver
history table exists, its corrected named, enabled and trusted discount
constraint must be present. A `HOLD` assessment, unexpected existing object,
or lack of metadata evidence means stop and inspect. Also reconfirm the
exact database and free-tier safeguards through Azure.

When the diagnostic explicitly reports EMPTY/PARTIAL with no unexpected
business rows, use the corrected `01_install.sql` again. The schema batches
use guarded CREATE and idempotent catalog insertion; CREATE OR ALTER updates
only reviewed Eventline views/procedures in that dedicated database. The prior
cross-column column-level CHECK is now a named table-level constraint.
The outer TRY/CATCH aborts later dynamic SQL batches after a failure.
A visible SCHEMA INSTALLED result is required before running any input.

## Manual order

All scripts are standalone queries, each **under 100 KB**, with no `GO`
separator or cross-click temp-table dependence. Run one query at a time in the
same approved database, and inspect each result before proceeding.

Use the following browser query editor calls (the combined versions):

1. `01_install.sql` — installs real cloud DDL/procedures/catalog. It refuses
   existing Eventline run history or nonempty Eventline business tables.
   Final row should be **SCHEMA INSTALLED** in the intended database.
2. `02_all_batches.sql` — actual four staged ingest calls in order;
   expected statuses: **ok, ok, ok, warning**. Each step has a manifest/run
   precondition and exact independently generated local metrics assertion.
   Final batch intentionally has two quarantined deliveries.
3. `03_all_replays.sql` — four exact staged replays; each must be **skipped**.
   It requires all initial manifests and verifies replay causes no additional
   committed manifests.
4. `04_verify.sql` — independent Azure procedure plus exact comparison of
   local expected state. Final row must read
   **PASS: Azure and SQLite fixture reconcile** with the expected database
   name, 57 Bronze deliveries, 54 Silver versions, 20 current lines,
   13 mart groups, 4 committed batches, 1 duplicate, 1 stale, 2 quarantined,
   13 distinct orders, 2,908,782 booked cents, 13 delivered lines,
   1 cancelled line, 4 skipped replays, 0 reconciliation issues.

If large query pasting/editor support is a problem, use
`02_batch_1.sql` through `02_batch_4.sql` **instead of (not after)**
`02_all_batches.sql`, then `03_replay_1.sql` through `03_replay_4.sql`
**instead of (not after)** `03_all_replays.sql`.
Each split query has the same state preconditions and exact staged payload;
it creates and removes only its own session-local #eventline_input.
If a combined query stopped midway, do not rerun it blindly. Read the actual
run ledger in the intended database first:

```sql
SELECT DB_NAME() AS connected_database;
SELECT run_id,batch_name,status,read_rows,inserted_versions,exact_duplicates,
 semantic_duplicates,stale_versions,late_arrivals,quarantined
FROM obs.pipeline_run ORDER BY run_id;
SELECT batch_id,batch_name,[bytes],sha256 FROM obs.batch_manifest ORDER BY batch_id;
```

Then use only the next split script whose preconditions match. A failed audit
row or unexpected state blocks this bundle; stop, inspect, and obtain
independent QA review. Never remove, reset, or overwrite persistent tables to
unblock it. No persistent DROP or DELETE for cleanup is included. Ordinary
Gold changed-group refresh DELETEs are the existing reviewed ingestion logic.

The editor must support multi-statement T-SQL, `sp_executesql`, session-local
temporary tables, procedure execution, and the permissions for the dedicated
database. Each logical step has its own `THROW` guards; do not proceed when
any error appears. Browser Query Editor may display only the last of several
result sets; the exact final verify row and individual query errors are the
release evidence, not a local expected JSON file or a generic successful
editor banner. If editor truncates hex SQL or disallows multi-statement queries,
do not weaken validation or cost settings. Stop or use approved existing ODBC
path with full free-tier guard.

## Actual Azure aggregate export and static rendering

After **actually observing** the live `04_verify.sql` PASS result in the
approved dedicated database, run `05_public_snapshot.sql`. This read-only
query reconciles again within a serializable transaction and shared ingest
lock, checks the 20-line smoke scope, and emits actual database aggregates.
The single result set contains exactly `part,total_parts,json_chunk` with
800-character chunks so browser-cell truncation is detectable. There are no
source filenames, source hashes, line/customer/order/event IDs, lineage,
database IDs, or credentials in this aggregate. Run labels are generic.
The SQL transaction only reads persistent tables and releases its lock.

Export the complete results as CSV (or copy all chunk rows exactly as
TSV with these three headers). Alternatively assemble all `json_chunk` cells
in increasing `part` order into one JSON file without adding spaces. A JSON
list of the exact three-field chunk rows is also accepted.

```sh
python render_actual_snapshot.py   --actual-export /path/to/ACTUAL-portal-result.csv   --site /path/to/new-empty-public-site   --receipt /path/to/new-live-receipt.json   --confirmed-live-pass
```

The renderer compares the **actual** export with the independently generated
local fixture for every aggregate, status/category/mart row, fixed quality
reason category and generic per-run metric. Duration must be a nonnegative
live integer but is not compared against local runtime. It rejects missing
or altered chunks, type/value mismatches and any private/additional fields.
Only the confirmed exact actual export is passed to the existing
`public_report` function; the local baseline is never used as rendered
Azure data. The receipt includes actual export SHA-256 and artifact hash
for the standard guarded deployment helper. The manual confirmation flag
means the operator directly observed a live PASS and provided the exact
actual portal result; the offline renderer cannot authenticate a browser
export independently. Do not use the local expected JSON in place of the
portal output or claim a live deployment based on a renderer exit alone.

The four local parser/validation tests exercise chunk integrity, redaction,
exact reference matching and refusal of expected-only data. They do not
render fake Azure data or execute SQL. Run them with
`python -m unittest -v test_snapshot_conversion.py`.

## Evidence limitations

The expected reference is generated from SQLite and passed local
reconciliation. A tiny 20-line fixture exercises duplicate, stale, late,
malformed and missing-field handling, but cannot establish production
throughput or every conflict path; in particular it does not include a
semantic duplicate (expected count zero). The broader cloud validation and
cost/hosting gates remain separate.

No T-SQL engine was available in this offline environment. SQL strings and
output sizes were inspected; actual Azure execution and the final live
verification result are still required. Disconnect the editor after smoke
and inspect remaining free quota. Do not leave recurring queries running.
This smoke does not provision or release a static web app.

## Verified live run

The [live Azure smoke evidence](../../docs/azure_live_smoke.md) records a real, bounded Azure SQL portal run. The automatic Azure CLI smoke pathway remains independently unverified. The public-facing aggregate HTML is in `../site/index.html`.
