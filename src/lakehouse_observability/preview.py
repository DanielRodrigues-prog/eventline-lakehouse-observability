"""Bounded, offline dry-run of one immutable JSONL payload against a SQLite snapshot."""
from __future__ import annotations

from collections import Counter
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time

from .contracts import REQUIRED
from .pipeline import (
    METRIC_NAMES, QUALITY_BUDGET, _ingest_payload, connect, consistent_read, initialize, verify,
)

MAX_BATCH_BYTES = 8 * 1024 * 1024
MAX_BATCH_ROWS = 5_000
MAX_WAREHOUSE_BYTES = 128 * 1024 * 1024
BACKUP_TIMEOUT_SECONDS = 30
PROCESS_TIMEOUT_SECONDS = 45
_RECORD_END = re.compile(rb"\r\n|\r|\n")
_KNOWN_REASONS = {
    "invalid_utf8", "invalid_json", "payload_not_object",
    "unsupported_schema_version", "discount_exceeds_line_gross", "event_before_order",
    "event_id_payload_conflict", "source_version_payload_conflict", "line_identity_conflict",
}


def _bounded_payload(batch):
    """Load a single regular file once; hash and simulate exactly these same bytes."""
    batch = Path(batch)
    if batch.suffix.lower() != ".jsonl":
        raise ValueError("preview requires one .jsonl file")
    # O_NONBLOCK makes a FIFO fail the regular-file check instead of waiting on a writer.
    # It has no effect on normal files. O_BINARY preserves original bytes on Windows.
    flags = os.O_RDONLY | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(batch, flags)
    except OSError:
        raise ValueError("preview batch could not be opened as a regular file") from None
    try:
        meta = os.fstat(fd)
        if not stat.S_ISREG(meta.st_mode):
            raise ValueError("preview batch must be a regular file")
        if meta.st_size > MAX_BATCH_BYTES:
            raise ValueError(f"preview batch exceeds {MAX_BATCH_BYTES} bytes")
        # Bound the actual read too, in case a file grows after its size check.
        # closefd=False keeps ownership of the descriptor in the finally block.
        with os.fdopen(fd, "rb", closefd=False) as stream:
            payload = stream.read(MAX_BATCH_BYTES + 1)
    finally:
        os.close(fd)
    if len(payload) > MAX_BATCH_BYTES:
        raise ValueError(f"preview batch exceeds {MAX_BATCH_BYTES} bytes")
    if not payload:
        raise ValueError("preview batch is empty")

    rows = 0
    last_end = 0
    for match in _RECORD_END.finditer(payload):
        rows += 1
        if rows > MAX_BATCH_ROWS:
            raise ValueError(f"preview batch exceeds {MAX_BATCH_ROWS} rows")
        last_end = match.end()
    if last_end < len(payload):
        rows += 1
    if rows > MAX_BATCH_ROWS:
        raise ValueError(f"preview batch exceeds {MAX_BATCH_ROWS} rows")
    return payload, rows


def _copy_snapshot(source, clone):
    """SQLite online backup copies one read transaction, including committed WAL data."""
    with consistent_read(source):
        page_size = source.execute("PRAGMA page_size").fetchone()[0]
        page_count = source.execute("PRAGMA page_count").fetchone()[0]  # pins snapshot
        if page_size * page_count > MAX_WAREHOUSE_BYTES:
            raise ValueError(f"preview warehouse exceeds {MAX_WAREHOUSE_BYTES} bytes")
        deadline = time.monotonic() + BACKUP_TIMEOUT_SECONDS

        def progress(status, remaining, total):
            if total * page_size > MAX_WAREHOUSE_BYTES:
                raise ValueError(f"preview warehouse exceeds {MAX_WAREHOUSE_BYTES} bytes")
            if time.monotonic() > deadline:
                raise RuntimeError("preview could not copy a warehouse snapshot in time")

        source.backup(clone, pages=128, progress=progress, sleep=0.05)


def _approved_schema(clone):
    """Fail closed on foreign or altered SQL definitions before executing their views.

    Preview is supported for the current Eventline warehouse schema, not arbitrary
    SQLite databases. Comparing actual SQL definitions also rejects added triggers.
    """
    query = "SELECT type,name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
    with closing(sqlite3.connect(":memory:")) as reference:
        initialize(reference)
        expected=[tuple(r) for r in reference.execute(query)]
    actual=[tuple(r) for r in clone.execute(query)]
    if actual != expected:
        raise ValueError("preview refused: unexpected warehouse schema; use a current Eventline warehouse")


def _summary(clone):
    return {
        "bronze_deliveries": clone.execute("SELECT COUNT(*) FROM bronze_delivery").fetchone()[0],
        "silver_versions": clone.execute("SELECT COUNT(*) FROM silver_version").fetchone()[0],
        "current_lines": clone.execute("SELECT COUNT(*) FROM fact_order_line").fetchone()[0],
        "mart_groups": clone.execute("SELECT COUNT(*) FROM mart_daily_channel_region").fetchone()[0],
        "accepted_watermark": clone.execute("SELECT MAX(event_time) FROM silver_version").fetchone()[0],
    }


def _safe_reason(reason):
    """Never echo arbitrary input field names, identifiers or raw JSON to stdout."""
    if reason in _KNOWN_REASONS:
        return reason
    kind, _, field = reason.partition(":")
    if kind == "unknown":
        return "unknown_field"
    if kind in {"missing", "invalid", "out_of_range"} and field in REQUIRED:
        return reason
    return "other_contract_reason"


def _reason_rows(clone, run_id):
    counts = Counter()
    for row in clone.execute(
        """SELECT q.reasons_json FROM quarantine q
           JOIN bronze_delivery b ON b.bronze_id=q.bronze_id
           JOIN batch_manifest m ON m.batch_id=b.batch_id
           WHERE m.run_id=?""", (run_id,)
    ):
        # One quarantined row may violate multiple reasons; count each safe code
        # at most once per row, regardless of how many unknown fields it has.
        counts.update({_safe_reason(code) for code in json.loads(row[0])})
    return dict(sorted(counts.items()))


def preview_file(db, batch, quality_budget=QUALITY_BUDGET):
    """Project a single batch on an in-memory SQLite clone, never write the warehouse."""
    if not 0 <= quality_budget <= 1:
        raise ValueError("quality_budget must be within [0,1]")
    db = Path(db)
    if not db.is_file():
        raise ValueError("preview requires an existing warehouse; run ingest first")
    batch = Path(batch)
    if batch.is_file() and db.samefile(batch):
        raise ValueError("preview warehouse and input must be different files")
    payload, input_rows = _bounded_payload(batch)
    # mode=ro is essential: backup source is never initialized, migrated or ingested.
    # SQLite may use its usual WAL/SHM bookkeeping for read locks.
    with closing(connect(db, readonly=True)) as source, closing(sqlite3.connect(":memory:")) as clone:
        clone.row_factory = sqlite3.Row
        clone.execute("PRAGMA foreign_keys=ON")
        # Large queries and temporary SQL structures should not spill raw source data to disk.
        clone.execute("PRAGMA temp_store=MEMORY")
        clone.execute("PRAGMA trusted_schema=OFF")
        _copy_snapshot(source, clone)
        # Backup progress is already time-bounded; independently bound all SQL
        # work on the clone (verification, simulation and projected reads).
        deadline=time.monotonic()+PROCESS_TIMEOUT_SECONDS
        clone.set_progress_handler(lambda: int(time.monotonic()>deadline),1000)
        try:
            _approved_schema(clone)
            prior_issues = verify(clone)
            if prior_issues:
                raise ValueError("preview refused: warehouse reconciliation failed; run verify")
            before = _summary(clone)
            # A fixed synthetic batch label avoids exposing a user-supplied filename.
            run = _ingest_payload(clone, "preview.jsonl", payload, quality_budget)
            if verify(clone):
                raise RuntimeError("preview simulation reconciliation failed; nothing applied")
            metrics = {key: run[key] for key in METRIC_NAMES}
            skipped = run["status"] == "skipped"
            result = {
                "mode": "preview",
                "source_write_performed": False,
                "projected_status": run["status"],
                "exact_replay": skipped,
                "input_sha256": sha256(payload).hexdigest(),
                "input_bytes": len(payload),
                "input_rows": input_rows,
                "quality_budget": quality_budget,
                "projected_quarantine_rate": (
                    None if skipped else metrics["quarantined"] / metrics["read_rows"]
                ),
                "projected_metrics": metrics,
                "quarantine_reason_rows": _reason_rows(clone, run["run_id"]),
                "snapshot_before": before,
                "projection_after": _summary(clone),
                "projection_reconciliation_passed": True,
            }
            if time.monotonic()>deadline:
                raise RuntimeError("preview processing deadline exceeded; nothing applied")
            return result
        except sqlite3.Error:
            if time.monotonic()>deadline:
                raise RuntimeError("preview processing deadline exceeded; nothing applied") from None
            # Don't echo arbitrary database object names and definitions to stdout/stderr.
            raise sqlite3.DatabaseError("preview could not read or reconcile the warehouse") from None
        finally:
            clone.set_progress_handler(None,0)
