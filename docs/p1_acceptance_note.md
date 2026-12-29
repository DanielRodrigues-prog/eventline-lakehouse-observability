# Product Owner acceptance — EL-05

Reviewed isolated delivered workspaces, source/docs and user-facing entrypoints.
This is local acceptance only, not an Azure, browser visual, public publication,
enterprise adoption, or cost/ROI claim.

## EL-05 · PASS — bounded local CLI dry-run slice

**Observed:** 8 preview regression tests passed. Independently ran the documented
CLI flow on a new 100-line synthetic seed-42 warehouse: initial ingest, preview
the next batch, explicitly ingest that same file from a separate directory,
verify, then preview exact replay. Preview returned 89 accepted versions,
89 updated lines, 88 late arrivals, 48 impacted mart groups and no quarantines.
Source SQLite main-file SHA-256 stayed unchanged and the pipeline audit count
remained 1 before explicit apply. All projected counters matched the subsequent
actual ingest, reconciliation passed, and replay preview returned skipped with
zero new processing counters.

**Acceptance:** preview uses a read-only SQLite snapshot and in-memory backup,
executes the original ingestion/reconciliation path, enforces batch/warehouse
caps, returns safe reason counters and projected duplicate/late effects, and
never applies. The separate ingest command is deliberate; existing
transaction/replay guards and the preview test cases cover rejection and
preservation. Public static report has no upload endpoint as designed.

**Deferred / action:** an integrated local operator UI and a one-file/hash-bound
apply are separate improvements (EL-07 / follow-up). Preview is explicitly
point-in-time; a changed file or intervening database write can invalidate it.
Before claiming a preview-to-apply guarantee, introduce an expected SHA/snapshot
check and refuse mismatches. Current docs correctly require re-preview after
changes. Ordinary SQLite WAL/SHM locking may occur; no DB content/audit mutation.

