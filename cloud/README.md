# Eventline Azure SQL + Static Web Apps (explicit free-tier deployment)

This is a distinct cloud implementation, not the SQLite report relabeled as
Azure. The Python client stages the original validated synthetic CDC contract,
and **T-SQL in Azure SQL Database** performs append-only Bronze capture, version
deduplication/conflict quarantine, Silver history/current selection, and
incremental Gold facts/marts. The cloud smoke command compares cloud row counts,
business totals, all mart rows and per-batch disposition metrics against a new
run of the tested SQLite reference. Only a reconciled cloud result can produce
the public dashboard and release receipt.

**Verification state:** local unit tests cover cloud code and fail-closed safeguards. Separately, a bounded real [Portal Azure SQL smoke](../docs/azure_live_smoke.md) verified the T-SQL and exact result parity; the original 100-line CLI/ODBC path remains separate. Static Web Apps was unavailable due regional policy; a dedicated App Service Windows Free (F1) plan hosted the validated static export via Kudu in Chile Central. See [hosting and exact HTML evidence](../docs/azure_live_smoke.md#hosted-snapshot-pass-on-azure-app-service-free-f1).

## Cost constraints: stop instead of paying

- Azure SQL Database **Free offer**, General Purpose Gen5 serverless,
  `useFreeLimit=true`, exhaustion behavior **AutoPause**, capped at 32 GiB,
  locally redundant backup. The official offer specifies recurring allowances
  of 100,000 vCore-seconds and 32 GB each of data and backup storage monthly,
  subject to eligibility and restrictions. The Microsoft Azure for Students
  **Starter** subscription is not eligible.
- Azure Static Web Apps **Free SKU** with a single static HTML snapshot (no
  API, Functions, private endpoint, custom paid domain, storage account,
  VM, Databricks cluster, Fabric paid capacity, Application Insights or
  external model). Free hosting has its own request, size and bandwidth quotas.
- The dashboard is **not a live database connection**: visitors cannot wake
  the database and no credential enters the web bundle. A manual cloud smoke
  run generates one immutable synthetic snapshot.
- The offer does not guarantee zero charges for an entire subscription,
  ancillary services, egress or independently created resources. Verify all
  resources and Cost Management separately; do not create anything if actual
  eligibility, billing properties or supporting costs are unknown.
- Never enable `BillOverUsage`, upgrade to a paid SKU, remove Free Limit,
  create a generic paid database, add an auto-running scheduler, or substitute
  a paid service when blocked. At free allowance exhaustion, stop until reset.

Official references: [SQL free tier and CLI verification](https://learn.microsoft.com/en-us/azure/azure-sql/database/free-tier?view=azuresql),
[SQL free tier FAQ](https://learn.microsoft.com/en-us/azure/azure-sql/database/free-tier-faq?view=azuresql),
[SQL CLI](https://learn.microsoft.com/cli/azure/sql/db),
[Static Web Apps plans](https://learn.microsoft.com/en-us/azure/static-web-apps/plans),
[Static Web Apps quotas](https://learn.microsoft.com/en-us/azure/static-web-apps/quotas),
[SWA CLI deploy](https://learn.microsoft.com/en-us/azure/static-web-apps/static-web-apps-cli-deploy).

## 1. Review and create approved resources manually, if eligible

No infrastructure is provisioned by the checked-in scripts. The owner first
confirms intended Azure tenant/subscription, offer eligibility, supported
region, existing logical server and resource group, remaining allowance,
required permissions, and potential supporting costs. Use a **new dedicated**
demo database and static app; do not modify or restore existing databases.

If a logical server is needed, use the Azure portal with the owner's explicit
approval, review the selected region and authentication method, and configure
an Entra administrator (preferred) or an approved SQL admin. Do not paste
passwords into chat, source control or terminal command arguments. Only allow
the approved client IP if a firewall rule is absolutely required. Never
use an all-address or Azure-services-wide firewall exception.

The following is a **manual example, not executed**, for an existing approved
server and resource group after eligibility and current CLI flag review:

```bash
az sql db create --subscription "$AZURE_SUBSCRIPTION_ID" \
  --resource-group "$AZURE_RESOURCE_GROUP" --server "$AZURE_SQL_SERVER" \
  --name "$AZURE_SQL_DATABASE" --edition GeneralPurpose --family Gen5 \
  --capacity 2 --compute-model Serverless --max-size 32GB \
  --backup-storage-redundancy Local --zone-redundant false \
  --use-free-limit true --free-limit-exhaustion-behavior AutoPause
```

**Immediately** inspect `az sql db show` for the exact resource, status,
`useFreeLimit=true`, `freeLimitExhaustionBehavior=AutoPause`, serverless SKU,
storage limit and local backup before connecting. If creation fails or
status is uncertain, stop and inspect; no blind retries or paid fallback.

Similarly, with explicit approval, manually create only a *Free* static app
without GitHub integration or backend:

```bash
az staticwebapp create --subscription "$AZURE_SUBSCRIPTION_ID" \
  --resource-group "$AZURE_RESOURCE_GROUP" --name "$AZURE_STATIC_WEB_APP" \
  --location "<owner-approved supported region>" --sku Free
```

Choose supported locations independently where appropriate. Re-read exact
Static Web App resource ID and `sku.name=Free`. Do not add Enterprise Edge,
linked services, APIs or GitHub build pipelines just for this demo.

## 2. Secure connection and guarded smoke test

Prerequisites: Python 3.11+, Azure CLI already authenticated to the approved
subscription, Microsoft ODBC Driver 18, Python `pyodbc`, and a SQL database
principal authorized to create the demo schemas/procedures and write/read
only in the dedicated database. Install pyodbc locally (not a cloud service):

```bash
python -m pip install "pyodbc>=5,<6"
export PYTHONPATH=src:cloud
# Set these environment values locally; placeholders are NOT secrets.
export AZURE_SUBSCRIPTION_ID="<approved-subscription-guid>"
export AZURE_RESOURCE_GROUP="<approved-group>"
export AZURE_SQL_SERVER="<approved-logical-server-name>"
export AZURE_SQL_DATABASE="<new-eventline-db>"
export AZURE_STATIC_WEB_APP="<new-static-site-name>"
export AZURE_SQL_AUTH=entra
```

Windows PowerShell uses `$env:VARIABLE="value"` and
`$env:PYTHONPATH="src;cloud"`. The Entra default uses an access token obtained
from the existing Azure CLI session for the Azure SQL resource and passes it
to the ODBC driver's token attribute in process memory. No token returned to
stdout. TLS certificate checking is enabled; ODBC connection pooling disabled.
If Entra is not approved/configured, a deliberate alternative is
`AZURE_SQL_AUTH=sql` plus `AZURE_SQL_USERNAME` and `AZURE_SQL_PASSWORD` securely
in the local process environment only; clear them immediately afterward.
Never use a hard-coded connection string.

```bash
python cloud/azure_eventline.py preflight
python cloud/azure_eventline.py preflight-swa
python cloud/azure_eventline.py smoke \
  --workspace workspace/azure-run-001 --lines 100 --seed 42 \
  --public-site workspace/azure-public-001
```

The smoke command rechecks Azure SQL Free+AutoPause before any connection.
It requires an empty, dedicated Eventline warehouse and fresh local paths.
It does not delete or reset any database. It installs T-SQL objects, generates
four small synthetic batches, ingests in order, verifies warehouse, replays
the same four files, then compares results with a fresh local SQLite run.
Default workload: 100 order lines, 297 raw deliveries, seed 42 reference:

| Reference metric | Expected tiny cloud smoke |
|---|---:|
| Raw rows | 297 |
| Accepted versions | 282 |
| Current facts | 100 |
| Exact/semantic duplicates | 11 |
| Quarantined | 4 |
| Stale versions | 5 |
| Distinct orders | 66 |
| Booked centavos | 17,096,591 |
| Exact content replays skipped | 4 |
| Mart groups | 55 |

These are **locally verified expected reference values**, not a cloud execution
receipt. The cloud run must actually produce them and reconcile, or stop.
Use `python cloud/azure_eventline.py verify` for an independently queried cloud
reconciliation after a completed smoke. The smoke cap is 250 order lines;
input cap 2,500 deliveries / 5 MiB per file. No background job consumes compute.

If a run fails midway, disconnect; inspect committed run/manifest status,
reason and free remaining usage before resuming. Do not rerun smoke against a
nonempty database: it intentionally refuses. A contributor may implement a
carefully reviewed incremental resume by invoking `ingest()` with the exact
remaining synthetic batches; content hashes will prevent duplicates. Never
DROP the database or reset real data to unblock a demo.

## 3. Publish only the verified synthetic snapshot on Free SWA

Review `workspace/azure-public-001/index.html` locally. The directory contains
only that static HTML, with aggregate metrics and generic run numbers. It
does not contain raw/lineage/customer data, names of source batches, SQL
server, IDs, tokens, or database connection details. The matching SHA-256
receipt is outside the public directory.

Install a currently supported [SWA CLI](https://learn.microsoft.com/en-us/azure/static-web-apps/static-web-apps-cli)
locally, ensure the owner explicitly authorizes a public synthetic dashboard,
then:

```bash
python cloud/deploy_static.py \
  --site workspace/azure-public-001 \
  --receipt workspace/azure-run-001/public_receipt.json \
  --confirm-public-synthetic
```

The release helper validates the exact artifact and receipt, rechecks both
Azure resource identities and free configurations, retrieves the exact app's
deployment token in memory and provides it only through
`SWA_CLI_DEPLOYMENT_TOKEN` to the local SWA deployment subprocess. No token
in shell arguments, files or logs. It refuses extra files, missing proof,
non-Free SKU or any error. No paid upgrade or creation path.

After an accepted release command, the owner verifies the returned HTTPS
hostname really serves the reconciled report and compares the visible values
to the cloud run. A command exit alone does not verify publication.

## 4. Post-run safety

- Disconnect SQL and all query editors (including Object Explorer), clear
  transient credentials and avoid health pings. The SQL free tier's documented
  idle pause is 15 minutes of inactivity; monthly exhaustion AutoPause is a
  separate billing safeguard.
- Monitor remaining free vCore-seconds and storage in SQL Overview and
  inspect Cost Management. Budgets/alerts are notification tools, not a universal
  hard spending cap. If unsupported or unexpectedly nonzero, stop, investigate,
  and do not authorize a paid fallback.
- Static visitors do not contact SQL. No service principal, managed API or
  automated refresh is created here.
- Any cleanup requires identifying dedicated resources and separate approval;
  never delete a shared group/server or unrelated resources.

## Local verification

```bash
PYTHONPATH=src:cloud python -m unittest discover -s cloud/tests -v
PYTHONPATH=src python -m unittest discover -s tests -v
node --test tests/dashboard.test.cjs
```

Local checks cover strict free configuration and exact IDs, rejected paid/
unknown tiers, typed staging, malformed records/raw-byte preservation,
file caps, SQL batch boundaries, reference drift detection, and public report
redaction/release receipt checks. These **do not compile or execute T-SQL**
against an actual SQL Server; the first verified Azure smoke is the integration
test. The local portable engine retains its original test suite.

## Implementation / topology limitations

One transaction per micro-batch, transaction-scoped application lock and
deterministic cursor for first-seen conflict semantics. This is intentionally
small-scale and serial to fit a learning workload. Production would use
set-based ingestion, scale tests, permissions separation, immutable source
storage, explicit data retention and reviewed operational workflows. No claim
of running Databricks, Spark, Fabric, Event Hubs, or an enterprise Azure
deployment is made.

## Approved alternative: Azure App Service Free F1

Only when a region is authorized and actual F1 availability is verified: one dedicated Windows plan and one code Web App, no paid addons or database connection. Basic publishing authentication, continuous deployment, Application Insights, Defender and VNet integration are disabled. The hosted asset is the server-side validated static aggregate HTML, not a backend. Verify its SHA-256 against the actual Azure receipt before copying it into the new site via Kudu/Entra and verify public HTTPS afterward. Do not modify old apps, bypass policy, use paid plans or publish secrets. See the [observed release evidence](../docs/azure_live_smoke.md).
