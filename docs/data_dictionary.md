# Data contract and dimensional model

## Input: order-line CDC v1

A UTF-8 JSON Lines micro-batch containing full-state snapshots. One delivery per
physical line. A source may deliver a version again, or deliver older versions
after newer ones. The contract is synthetic and versioned.

| Field | Type | Meaning |
|---|---|---|
| schema_version | int | Exact supported contract: 1 |
| event_id | string | Stable delivery ID, prefix EVT-; immutable event identity |
| line_id | string | Stable line ID, prefix LIN-; CDC entity key |
| order_id | string | Stable order ID; orders may contain multiple lines |
| customer_id | string | Synthetic pseudonym, prefix CUS-; immutable per line |
| product_id | string | SKU-001 to SKU-050; immutable per line, mapped to category |
| source_version | int | Positive source-side revision; ordering authority |
| event_time | UTC RFC3339 string | Business event time; may be older than prior watermark |
| order_created_at | UTC RFC3339 string | Original order timestamp; KPI calendar uses UTC date |
| channel | enum | app, web, marketplace |
| region | enum | SE, S, NE, CO, N |
| status | enum | placed, paid, shipped, delivered, cancelled |
| quantity | int | Positive quantity, capped at 1,000 |
| unit_price_cents | int | Positive integer BRL centavos |
| discount_cents | int | Total line discount in integer centavos, 0 ≤ discount ≤ gross |

Cross-field constraints: event time cannot precede order creation; JSON
must not contain duplicate keys or non-finite values; unknown fields are
rejected at contract v1. Older schema versions and future unsupported versions
go to quarantine. Full schema: [order_line_v1.schema.json](../contracts/order_line_v1.schema.json).

## Bronze and operational metadata

| Relation | Grain / key | Notes |
|---|---|---|
| batch_manifest | SHA-256 content hash | File name, byte count, processed timestamp, originating run |
| bronze_delivery | (batch_id, line_number) | Exact raw line bytes, decoded text, event ID if parseable, disposition |
| quarantine | bronze_id | JSON array of reason codes, detection time |
| pipeline_run | run_id | One audit row for each ingestion attempt, including replays and failures |
| event_registry | event_id | Canonical payload digest and first accepted delivery pointer |

Contract-invalid records are not registered. A valid incoming event reusing an
existing ID with a different payload is quarantined. Equal line/source_version
with different payload is also quarantined. If two conflicting valid payloads
are first observed in the same input, first accepted wins; no arbitration
authority is invented.

## Silver

| Relation | Grain / key | Notes |
|---|---|---|
| silver_version | (line_id, source_version) | Accepted history, including stale versions, source pointer, semantic payload digest |
| silver_current | line_id | FK to highest observed source_version |
| v_silver_current | line_id | Join to current full snapshot |

`source_version` controls precedence, never event-time or ingestion order.
The reference lab allows retroactive corrections to mutable state, date,
channel and region. It does not infer a lifecycle transition model from
arrival order. Order/customer/product identity changes are rejected; source
version gaps are permissible because each event is a full-state snapshot.

## Gold

| Relation | Grain / key | Notes |
|---|---|---|
| dim_product | product_id | Synthetic fixed SKU-to-category map |
| dim_channel | channel | Allowed sales channels |
| dim_region | region | Regional code and descriptive name |
| dim_date | date_key | Observed order-created UTC dates |
| fact_order_line | line_id | Current snapshot with calculated gross and booked net revenue |
| mart_daily_channel_region | (date_key, channel, region) | Line, status, unit and revenue aggregates; distinct orders per group |
| v_lineage | line_id | Fact → accepted version → bronze row → batch hash |

**Booked revenue:** quantity × unit_price_cents − discount_cents for paid,
shipped, or delivered. Placed/cancelled have zero booked revenue. This is not
recognized GAAP/IFRS revenue, refunds or cash flow. A cancellation retains
its order-line fact and removes booked revenue. `distinct_orders` is
non-additive across groups; calculate it from facts at the desired grain.

## Run ledger definitions

- read_rows: physical input lines in this newly processed batch.
- inserted_versions: unique accepted versions, including stale history.
- exact_duplicates: same event ID + same canonical payload.
- semantic_duplicates: alternate event ID + equivalent line/version payload.
- updated_lines: distinct lines whose current version advanced during this run.
- stale_versions: newly accepted versions lower than the already-current version.
- late_arrivals: newly accepted versions whose event_time is strictly older
  than the **previous committed** max event time. This may overlap stale_versions.
- quarantined: rejected raw rows; a row may have several reason codes.
- mart_groups_rebuilt: old/new affected groups recalculated; group can become empty.
- status: ok, warning (quarantine ratio strictly exceeds configured budget),
  skipped (content hash already committed), failed (transaction rolled back).
- max_event_time: accepted-event watermark after a committed batch.
- duration_ms: measured local wall time; not a performance SLA.

Accounting invariant: read_rows = inserted_versions + exact_duplicates +
semantic_duplicates + quarantined. applied deliveries = inserted_versions −
stale_versions.
