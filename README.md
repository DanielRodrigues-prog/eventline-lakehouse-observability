# Eventline · Lakehouse Observatory

> Reliable order-line CDC, from immutable deliveries to reconciled BI marts.

**Python • SQL • Azure SQL • App Service • SQLite • CDC • Medallion architecture • Data quality • Lineage • CI**
  
A local-first **data engineering portfolio lab**. Synthetic Brazilian retail
events arrive at least once, out of order, and occasionally malformed. The
pipeline makes those failures visible and produces consistent business facts
without paid services, API keys or company data.

**[Live Azure dashboard](https://eventline-portfolio-web-hbe7cahtdycvhuap.chilecentral-01.azurewebsites.net/)** · [Verified live cloud evidence](docs/azure_live_smoke.md) ·
[Dashboard preview (larger local reference)](docs/index.html) ·
[Português](docs/pt-br.md) · [Data dictionary](docs/data_dictionary.md) ·
[Databricks migration design](docs/databricks_port.md)

## Problem → action → demonstrated result

| Problem | Engineering response | Verified demo result |
|---|---|---:|
| Object-storage batch retried | SHA-256 manifest + atomic transaction | **4/4** replay batches skipped |
| Duplicate CDC delivery | Exact event ID and semantic line/version dedup | **691** duplicate rows suppressed |
| Late or out-of-order events | Version-gated current view, retained historical revisions | **302** stale versions retained |
| Inconsistent payloads and schema failures | Strict contract + raw quarantine | **197** rejected rows isolated |
| Corrections move aggregate groups | Refresh both old and new date/channel/region groups | **435** final mart groups |
| Silent KPI drift | Independently recompute all gold facts and groups | **Full reconciliation passed** |

The seeded demo (6,000 synthetic order lines, seed 42) accepted **17,038 unique
versions from 17,926 raw deliveries**, covering **3,797 distinct orders**.
The 6,000 current facts reconcile to the historical maximum version. It
recorded 10,460 late accepted versions relative to the previous committed
watermark (late and stale may overlap). The simulated booked net revenue was
R$ 9,460,842.79; it is a test fixture, not employer savings or audited sales.

## Architecture

```mermaid
flowchart LR
    A["Synthetic JSONL micro-batches"] --> M["SHA-256 manifest · replay gate"]
    M --> B["BRONZE<br/>raw bytes + delivery metadata"]
    B --> C{"Versioned contract"}
    C -->|Invalid| Q["Quarantine<br/>reason codes + raw pointer"]
    C -->|Valid| D{"Event ID / logical version<br/>dedup & conflict check"}
    D -->|Conflicting| Q
    D -->|Repeat| R["Duplicate disposition"]
    D -->|Unique| S["SILVER<br/>immutable version history"]
    S --> V["Current view<br/>highest source_version"]
    V --> G["GOLD<br/>order-line facts + dimensions"]
    G --> O["Incremental daily marts<br/>old + new group keys"]
    O --> P["Interactive offline dashboard<br/>CSV / JSON / optional Parquet"]
    M -.-> L["Run audit & lineage"]
    Q -.-> L
    D -.-> L
    O -.-> L
    L --> P
```

One local transaction atomically commits the manifest, raw deliveries,
quarantine, version history, current pointer, facts, dimensional aggregates and
run audit. A content-addressed replay creates a skipped audit entry without
duplicating data. A failed transaction is rolled back and the input remains
eligible for retry.

**Correctness over appearance:** every physical input row receives a
disposition. Conflicting data is never silently merged. Older versions stay in
history and never overwrite the current version. For changes of region,
channel, date or value, incremental aggregate recalculation includes both
prior and new group keys.

## Run it (offline, no services)

Requires Python 3.11+. From the cloned repository, macOS/Linux:

```sh
export PYTHONPATH=src
python -m lakehouse_observability demo --workspace workspace --lines 6000 --seed 42
python -m lakehouse_observability verify --db workspace/lakehouse.sqlite
python -m unittest discover -s tests -v
python examples/query.py workspace/lakehouse.sqlite
```

Windows PowerShell: set `$env:PYTHONPATH = "src"` then run the same Python
commands. Alternatively, install the package locally with
`python -m pip install -e .` and use the `lakehouse` CLI.

Open `workspace/report/dashboard.html` in any browser. No backend is required.
Use channel and region filters to explore business performance; scroll to see
the pipeline dispositions, quarantine reasons and per-batch run ledger.
The [checked-in demo](docs/index.html) is a snapshot from a verified run.

### Step-by-step / incremental operation

```sh
python -m lakehouse_observability generate --output incoming --lines 6000 --seed 42
python -m lakehouse_observability ingest --incoming incoming --db warehouse.sqlite
python -m lakehouse_observability ingest --incoming incoming --db warehouse.sqlite
python -m lakehouse_observability verify --db warehouse.sqlite
python -m lakehouse_observability report --db warehouse.sqlite --out report
```

Put new JSONL batches in the source directory to simulate incremental source
delivery. Files are processed in lexical order; content identity is independent
of file name. The generator and demo require a fresh, empty directory; prior source files and warehouses are never overwritten. The report and verification use a consistent read-only snapshot.

The default quarantine budget is 2% per committed file. The intentionally
corrupted final synthetic batch exceeds it and receives a warning, while valid
records remain committed. To fail a scheduler on warnings:

```sh
python -m lakehouse_observability ingest --incoming incoming --db warehouse.sqlite --quality-budget 0.02 --strict
```

Strict mode returns exit code 2 if a newly committed batch exceeds budget.
A content replay is skipped rather than counted as fresh quality traffic. An
unexpected ingestion exception rolls back the affected batch and records a
failed audit entry.

### Preview a batch before applying (local dry-run)

Preview one pending, nonempty JSONL file against the committed state of an
existing SQLite warehouse. Example using **only synthetic inputs** and fresh
directories (macOS/Linux):

```sh
lakehouse generate --output preview-demo/generated --lines 200 --seed 42
mkdir preview-demo/initial preview-demo/pending
cp preview-demo/generated/01_initial.jsonl preview-demo/initial/
lakehouse ingest --incoming preview-demo/initial --db preview-demo/warehouse.sqlite
lakehouse preview --db preview-demo/warehouse.sqlite --batch preview-demo/generated/02_updates.jsonl
# Optional: apply just the inspected file by explicitly placing it in a fresh pending directory.
cp preview-demo/generated/02_updates.jsonl preview-demo/pending/
lakehouse ingest --incoming preview-demo/pending --db preview-demo/warehouse.sqlite
lakehouse verify --db preview-demo/warehouse.sqlite
```

Preview runs the **same** ingestion transaction and reconciliation code on a
private in-memory SQLite backup of the source's consistent, read-only
snapshot. It returns projected exact and semantic duplicates, stale/late
versions, quarantined rows, impacted current lines and mart groups, quality
status, aggregate contract reasons, input size/count/SHA-256 and before/after
counts. An exact replay reports `skipped` and zero projected processing
metrics; no new audit row is added to the real warehouse. Reason totals count
affected rows per safe code; several distinct codes can apply to a row.
Unknown field names are intentionally grouped into `unknown_field` rather
than echoed. No raw payload, event identifier, filename, credential or source
record is included in the JSON output.

- Fixed safety limits: a regular, nonempty `.jsonl` file up to **8 MiB and
  5,000 physical rows**, and a warehouse snapshot up to **128 MiB**. The current Eventline schema must match exactly (including views/triggers); backup is limited to 30 seconds and SQL clone processing to 45 seconds. Missing,
  special, oversized or non-warehouse inputs fail without creating anything.
- `--quality-budget` defaults to 0.02. Warning projections exit 0 by default,
  or 2 with `--strict`. Input/reconciliation errors exit 1. Preview never
  applies, even when the projected quality status is `ok`.
- The source connection uses SQLite's read-only mode and online backup; SQLite
  may maintain its ordinary WAL/SHM lock bookkeeping, but no source row,
  database content or pipeline audit is written by preview. No persistent copy
  of the warehouse is created. The clone is discarded, including on failure.
- Preview is a point-in-time projection, not an authorization or reservation:
  changed input bytes or intervening warehouse writes can change the eventual
  outcome. Compare input hashes and re-preview if the warehouse or batch
  changed. The existing `ingest` command is the explicit, separate apply step.
- This is a local CLI; the publicly downloadable static dashboard does not
  offer an upload endpoint or run preview on a server.

Regression coverage: projection compared against actual ingest, source
database/WAL bytes and table/audit preservation, malformed records,
redacted arbitrary field names, exact replay, row/byte/warehouse caps,
mixed line endings, missing/invalid paths, concurrent committed writer,
corrupt warehouse refusal and CLI strict/error exit codes.

### Optional Parquet export (verified locally)

```sh
python -m pip install '.[parquet]'
lakehouse export-parquet --db workspace/lakehouse.sqlite --out workspace/parquet
```

Exports 13 relations across bronze, silver, gold and observability as Parquet
snapshots. All 13 files were locally read back through PyArrow 25.0.1 in the full
demo. See [Spark / Databricks port](docs/databricks_port.md): it is a migration
design, not a claim that a Databricks cluster or a Delta table was deployed.
The optional SQL example illustrates version-gated Delta MERGE on already
validated input and is **not executed**.

## Azure SQL + Static Web Apps cloud port

See [cloud deployment runbook](cloud/README.md) and [verified real Azure SQL smoke](docs/azure_live_smoke.md). A distinct T-SQL Bronze/Silver/
Gold implementation ingests the existing synthetic data and compares actual
Azure SQL results with the portable reference. Guards refuse a database unless
the Free offer and AutoPause are verified and refuse static hosting unless its
exact resource has Free SKU. The public site is a static, reconciled snapshot
(no SQL connection from the browser). A bounded real Portal Azure SQL run reconciled exactly. The hosted HTTPS snapshot is live on Azure App Service Free (F1), independent of SQL authentication. The original CLI/ODBC path remains a separate verification gate.

## Quality and observability

| Contract check | Behavior |
|---|---|
| Invalid JSON, duplicate JSON keys, nonfinite or invalid UTF-8 | Quarantine raw bytes |
| Missing/unknown fields, enum or schema version mismatch | Quarantine with stable reason codes |
| Invalid quantity/price/discount or timestamp relation | Quarantine with full field violations |
| Same event ID + same canonical payload | Exact duplicate; no second version |
| Same logical version + equivalent payload, different event ID | Semantic duplicate |
| Same event ID or logical version + inconsistent payload | Quarantine collision |
| Changed immutable order/customer/product identity | Quarantine line identity conflict |
| Lower unseen source version | Accept into history as stale; do not update gold |

Lineage query:
```sql
SELECT line_id, source_version, event_id, batch_name, sha256, line_number
FROM v_lineage WHERE source_version = 5 LIMIT 10;
```

Each fact links to its accepted revision, original raw row and immutable batch
hash. The run ledger exposes started/finished timestamps, durations, inserted
versions, duplicates, late/stale counts, quarantine counts and impacted groups.
The independent `verify` command checks foreign keys, max-version selection,
field-level fact derivation, bidirectional full mart reconciliation, row
accounting, quarantine dispositions and lineage.

## Repository layout

```
contracts/                  Explicit CDC JSON Schema
src/lakehouse_observability/
  contracts.py              Contract validation and canonical hashing
  generator.py              Deterministic synthetic CDC fixtures
  pipeline.py               Atomic ingestion and changed-key refresh
  preview.py                Bounded local dry-run on a read-only snapshot
  schema.py                 Dimensional model and SQL view definitions
  report.py                 Read model, HTML/CSV/JSON, optional Parquet
  cli.py                    Reproducible entry point
  dashboard_template.html   Local-only interactive report
sql/analytics.sql            Six analytical and lineage examples
examples/query.py            Read-only SQL entry point
examples/databricks_reference.sql
tests/                       Unit and integration checks
docs/                        Demo output, dictionary, engineering decisions
.github/workflows/ci.yml     CI on Python 3.11 / 3.12
```

## Verification

The local reference was exercised on Python 3.12 using the commands above.
The 18 Python tests and 3 Node dashboard tests passed locally. The test suite includes replay by content/filename, exact and semantic duplicate
handling, event/version conflicts, line identity, late higher and lower
versions, group movement, cancellation, invalid input, schema checks,
transaction rollback/retry, corrupted mart detection, and a complete synthetic
pipeline with replay. GitHub Actions workflow is supplied; a remote CI run
is not claimed until the repository is published and Actions actually executes.

Machine-readable results: [metrics.json](docs/demo/metrics.json).
Curated business output: [daily_mart.csv](docs/demo/daily_mart.csv).

## Scope and provenance

Every customer, product, order and commercial amount here is generated. No
confidential employer data, customer information, production access or actual
financial impact is represented. This is an **AI-assisted portfolio project**:
review the implementation, rerun the demonstrations and be prepared to explain
the design decisions before presenting it. See [engineering decisions and
limitations](docs/engineering_decisions.md). This prototype uses a single local
writer and bounded micro-batches; it does not claim a distributed streaming
deployment.

## Product management & release quality

- [Product requirements and acceptance criteria](docs/product_requirements.md)
- [Portfolio product strategy](docs/product_suite_strategy.md)
- [Release handoff and QA gates](docs/product_release_gate.md)
- [Independent QA findings and evidence](docs/qa_release_report.md)
- [Independent QA follow-up on local workflows](docs/qa_release_followup.md)
- [Release manager risk register and go/no-go gates](docs/release_management.md)
- [v0.3 release manager checkpoint](docs/release_manager_v03.md)
- [Release manager acceptance of live Azure demo](docs/release_manager_azure_demo.md)
- [PO acceptance for local batch preview](docs/p1_acceptance_note.md)

These documents distinguish shipped capabilities from proposed backlog; the product-ready decision depends on verified acceptance and deployment evidence.
