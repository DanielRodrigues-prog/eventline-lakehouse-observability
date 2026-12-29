# Engineering decisions and limitations

## Why not run a cluster for a portfolio demo?

The reference lab is designed for an engineering reviewer to reproduce on a
laptop in minutes. Python standard library + SQLite provides transactionality
and SQL without services, credentials or downloads. The optional Parquet
snapshots connect the lab to a distributed analytics ecosystem. It is not a
distributed engine, a streaming broker, or a cloud benchmark.

## Correctness choices

- **Two deduplication identities.** Content hash prevents whole-file replay;
  event ID prevents repeat event delivery; line/version semantic hash handles
  equivalent revisions with an alternate event ID. Different payload at an
  equal key is a data-quality incident, not silently overwritten.
- **Mutable business state / immutable history.** A late higher revision can
  correct a current snapshot, while a late lower revision only enriches audit
  history. Source version, not event clock, is the precedence authority.
- **Dirty records isolated.** Each row has a disposition; byte-accurate raw
  payload and all reason codes are retained. A configurable quarantine budget
  raises a warning; strict CLI mode returns exit 2 after committed warning
  batches for scheduler integration. Failures use transaction rollback.
- **Targeted aggregate refresh.** Current fact changes are collected and old AND
  new (date/channel/region) groups are rebuilt. A group that empties is removed.
  Full independent reconciliation validates the optimized path.
- **Integer cents.** Amounts are not computed in binary floating point.
- **No PII.** All order/customer IDs, timestamps, prices and status data are
  fabricated by deterministic seeded generation.

## Explicit limits

- Reads each micro-batch into memory and serializes one writer; appropriate
  for this demonstration, not a multi-terabyte parallel ingestion service.
  Production should stream/meter bytes, enforce row-size limits, and separate
  untrusted raw storage from analytics access.
- Content identity is by exact bytes (file order and formatting included).
  Reordered payloads are new bronze deliveries but deduplicate semantically.
- Full state snapshots allow source_version gaps; no tombstone/deletion or
  partial-update protocol is implemented. Add them only with a clear source
  contract.
- First accepted version wins if contradictory valid records simultaneously
  arrive at the same logical version. A production system may require source
  escalation or a signed authoritative correction event.
- Local audit timestamps and measured runtime vary between executions. Seeded
  business facts and dispositions are reproducible, not wall-clock metrics.
- Watermark is global for this single synthetic source contract. In real
  systems use scoped watermarks per source/partition and an agreed lateness SLA.
- Reports include only synthetic data. Real bronze and quarantine often
  contain PII; apply retention, access controls and redaction before exporting.
- The sample UI is a static, self-contained dashboard; no deployed service,
  live authentication or concurrent dashboard server is implied.
- Spark / Delta / Databricks guide is an untested deployment design; not an
  implementation claim. No cloud bills or credentials needed for local demo.
