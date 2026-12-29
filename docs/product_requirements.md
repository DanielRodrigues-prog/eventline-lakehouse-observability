# Eventline — Data reliability console
**PRD · v0.2 · PO proposal, not shipped**

## Outcome and audience

A local-first operational console for reliable synthetic order-line CDC. A data operator can investigate a suspect micro-batch, understand why rows were rejected or intentionally deduplicated, verify serving metrics, and decide whether to proceed, inspect or pause. Not an enterprise monitoring SaaS or production SLA.

Primary user hypothesis: junior data engineer / analytics operator receiving repeated, late or imperfect input. Secondary: BI analyst needing confidence in current facts and scope; interviewer reviewing technical correctness.

**Value:** make quality and CDC decisions inspectable at the same grain where faults occur. A good result can contain a visible warning, preserved valid facts and enough evidence to diagnose it.

## Baseline evidence

The local implementation provides deterministic synthetic JSONL, immutable raw deliveries, SHA-256 manifest, versioned Silver, Gold facts/daily mart, quarantine, dedup, replay skip, reconciliation, CSV/JSON/optional Parquet and a static dashboard with region/channel filters. Original 6,000-line fixture: 17,926 raw rows, 17,038 accepted versions, 691 duplicates, 197 quarantine, 302 stale versions, 6,000 current facts; four repeated files skipped. These are simulation results.

The existing UI shows global pipeline health and a run ledger, while region/channel filters affect business cards and revenue. Status/category panels are global. There is no clear run selection, incident detail or guided response, despite existing SQL lineage. The Azure port has a locally checked guard and T-SQL candidate; actual Azure integration is not established by those checks.

## User journeys

### A — Investigate the warning

1. Open the demo: dataset identity, date/watermark, report creation time and health are visible without hunting.
2. See warning and select affected run.
3. Detail shows input count, accepted versions, duplicate, quarantine, stale/late (may overlap), actual quality percentage and configured threshold.
4. Inspect reason list and an approved synthetic example; distinguish replay, stale history and actual data conflict.
5. Choose next review: inspect source / ask source owner to correct / no action (expected replay). No automatic replay, deletion or source-owner contact.
6. Copy/download incident summary, exact identifiers only in authorized local view; public mode generic synthetic IDs.

Target: QA explains top reason and chooses a safe action within 3 minutes.

### B — Trust a business metric

Select region/channel/date scope or reset. Cards and daily revenue match chosen scope; global-only panels unmistakably labeled. Read booked-revenue definition (paid/shipped/delivered gross less discount, not accounting revenue), exact units and watermark. Inspect reconciliation badge, export filtered exact cents. No records or zero denominator yields a clear N/A/empty state.

### C — Evaluate a new local batch (follow-on)

Select an allowed synthetic file/preset in local workspace, never public site. Preview contract/size validation without mutations; explicitly apply to named workspace. Atomic ingestion displays manifest, dispositions and reconciliation; preserve previous complete output until verified. Exact replay visibly skips. Failure rolls back and communicates remediation; no partial-success label.

## Information hierarchy

- Header: Synthetic demo / Local workspace / Verified Azure snapshot, backend, creation timestamp, data watermark and health.
- Incident inbox: warning count, quarantine ratio, most recent processed batch, run-selection control.
- Run detail: accounting, actual reason categories, expected replay, late/stale meaning, threshold result and safe next-action guidance.
- Business view: explicit filter scope with date range, reset and scoped export; metric definitions.
- Audit: run ledger and a current-vs-history explanation; exact lineage local only or preselected synthetic examples.
- Footer: provenance, limitations, no suggestion of live refresh.

## Prioritized backlog & acceptance

Priority measures task impact. S/M/L are relative size, not deadlines.

| ID / priority | User story / change | Acceptance criteria |
|---|---|---|
| **EL-01 / P0 / S** | Snapshot truth and scope. | Given a generated demo, header exposes synthetic/local identity, generated timestamp and accepted watermark; Azure label only on verified Azure report. Changing filters recalculates affected cards/chart; global status/category/pipeline panels remain explicitly global. Reset restores originals; no-match view avoids NaN/Infinity or misleading zero. Controls keyboard operable. |
| **EL-02 / P0 / M** | Investigate a specific warning. | For deterministic warning run, selection shows read/inserted/duplicate/quarantine/stale/late counts, threshold and actual ratio matching ledger. Top reason counts **actual per-run**, never global counts mislabeled per-run. If existing history lacks reasons, derive via bronze→manifest→quarantine or mark unavailable. Replay row visibly shows skip/no new data. |
| **EL-03 / P0 / M** | Safe next action and evidence summary. | Given warning/failed/skipped run, distinguish contract breach, conflict, expected duplicate and stale history. Compact incident summary has identifier, scope, counts, reason categories, threshold state and suggested safe next review. No mutation, external communication or automatic replay. Public artifact excludes raw payloads, credentials and private source names. |
| **EL-04 / P0 / S** | Monetary and reconciliation clarity. | Original fixture accounting and Gold facts reconcile exactly. Filtered revenue matches selected group cents; distinct-order totals at correct grain; booked vs recognized revenue and display rounding explicit. On failed reconciliation, bad state visible; not a verified report. |
| **EL-05 / P1 / M** | Local batch preview / dry run. | Permitted JSONL within capped size/rows returns contract reason counts and duplicate/late impact where determinable against a staged copy. Original warehouse state unchanged. Invalid input returns useful error. Explicit apply only; failure rolls back; exact replay skips. Public demo has no upload. |
| **EL-06 / P1 / M** | Scoped export and lineage lookup. | CSV selected date/channel/region with machine-readable integer cents; row counts/sums match scope. Operator can inspect permitted synthetic current line version/source in local read-only lookup. Public only approved aggregate or synthetic selected example. |
| **EL-07 / P1 / M** | Local workflow UI without paid services. | Fresh install can open sample or loopback-only interface and perform guided flow with no account/network. State changes explicit, output directory safe, no background jobs. Leaves readable report if Azure unavailable. |
| **EL-08 / P2 / L** | Verified Azure Free snapshot. | Preflight requires exact eligible resource, useFreeLimit=true, AutoPause, intended free-compatible SKU and storage constraints, plus explicitly Free SWA. Actual cloud smoke reconciles counts/cents/marts and replay vs local; disconnect, verify remaining allowance and exact HTTPS content. Failure blocks Azure claim and paid fallback. |
| **EL-09 / Deferred** | Distributed streaming / real ERP. | Requires separately authorized source data, real throughput/latency discovery, security and retention; not v0.2, no paid resource. |

Technical guardrails: preserve existing CDC semantics/gold grain/portable engine. Use free local tooling. Public demo is static synthetic only. Do not silently mutate a source or claim a real cloud diagnosis from a local fixture.

## Product acceptance test matrix

| Case ID | Scenario | Expected operator-visible behavior |
|---|---|---|
| E-AC01 | Original 6,000-line demo | 17,926 raw; 17,038 versions; 691 duplicates; 197 rejects; 6,000 current; correct dataset/backend/watermark. |
| E-AC02 | Select warning | Actual run-specific reasons/threshold/ratio and next review; not global reasons mislabeled. |
| E-AC03 | Select skipped | No new input/facts, clear idempotent replay explanation. |
| E-AC04 | Late lower vs higher revision fixture | Lower accepted history does not overwrite; higher correction applies; old/new mart groups reconcile. |
| E-AC05 | Invalid JSON / UTF-8 / contract / event collision | Rejected isolated; valid rows preserved; no unsafe public raw output. |
| E-AC06 | Filter, reset, no rows | Scoped cards exactly match SQL cents; global charts marked; empty message. |
| E-AC07 | Forced transaction failure/mart corruption | Rollback and verifier detect mismatch; release refused. |
| E-AC08 | Keyboard/mobile | Warning journey complete; scroll confined to tables; focus visible; no JS errors. |
| E-AC09 | Public artifact | No secrets, raw/customer data, private file names, API or upload controls; offline rendering. |
| E-AC10 | Cloud free guard (mock + real if approved) | Paid/unknown/wrong resource blocked before connection. Real checks separate, never simulated as success. |

QA records revision/environment and expected/observed/pass/fail/blocked. Existing developer tests inform fixtures, not independent browser sign-off.

## Release decision & metric

Proposed adoption target: warning investigation completed in ≤3 min with correct explanation of replay vs reject and no unsafe action. Measure a disclosed task walkthrough; no productivity/savings claim.

Release requires zero P0 defects, exact disposition/mart reconciliation, clear scope and snapshot labels, successful task journey and accessible controls, reviewed synthetic public output and honest deployment state. P1 can remain roadmap only if marked absent from current release.
