# Release acceptance — Eventline Azure static synthetic demo

**Release Manager decision: GO for the public static synthetic smoke demonstration.** This is a bounded portfolio release, not approval of a production data platform or a live application/backend.

## Verified release evidence

- Public HTTPS: [Eventline — Lakehouse Observatory](https://eventline-portfolio-web-hbe7cahtdycvhuap.chilecentral-01.azurewebsites.net/). An independent browser visit successfully rendered the page anonymously, with **Reconciliation passed**, 57 Bronze deliveries, 54 Silver versions, 20 Gold current facts, and two quarantined raw deliveries (3.51%). The footer explicitly labels all data synthetic and identifies Azure SQL-generated aggregates. Four of eight ledger attempts were skipped replays.
- Independently exercised the public dashboard's channel and run-status filters: selecting **app** rendered booked revenue of **R$18,060**; selecting **Replay skipped** displayed **4 of 8** reconciled run attempts. No private identifiers are included in this record.
- Engineering reported a successful live Azure SQL tiny-fixture smoke: 57 Bronze / 54 Silver / 20 facts / 2 quarantine / 4 replay skips / 0 reconciliation issues. The exported aggregate dashboard SHA-256 is `3e63bb72e10f84ed34794784e129ab7ad3f75c9d097f9c1e803fa6be43f6d35b`. Engineering verified the deployed artifact against this hash after copying the pinned public GitHub revision `43b87279f88987e4783edb44fcca2188f7c05e6f`.

## Hosting and safety

The intended Static Web Apps Free route was blocked by regional policy; the Free F1 App Service route in Brazil South was blocked by quota. Engineering instead verified deployment using a dedicated Windows App Service **Free (F1)** in permitted Chile Central. The SQL free allowance/AutoPause safeguards and Microsoft Entra-only access were verified previously, and the coordinator confirms the SQL firewall was closed after the smoke. The site serves a pinned aggregate HTML snapshot, with no live SQL-connected backend, credentials, employer data, user uploads or public database connection. No paid App Insights, Defender, VNet or extra database was provisioned as part of this release.

## Decision boundary and follow-up

- **GO:** public static demonstration at the exact URL above; a real Azure SQL proof-of-execution on the tiny synthetic fixture.
- **Not approved / not claimed:** production use, enterprise data, larger-scale cloud workload or SLA, general adversarial/cloud concurrency parity, browser-to-database connection, ongoing live ingestion, real-world financial savings, or a whole-subscription guarantee of zero charges.
- **Follow-up:** the coordinator scheduled review of Azure actual usage/cost data. Retain free-tier safeguards; stop if a charge, unknown pricing or tier change is detected. Do not automatically upgrade or enable paid supporting services.

This closes the hosting HOLD for the static synthetic smoke only. Further scope requires its own release gates, tests and cost review.
