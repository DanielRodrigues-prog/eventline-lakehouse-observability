"""EL-05: independently observable dry-run semantics and safety regressions."""
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from lakehouse_observability.contracts import canonical_json
from lakehouse_observability.pipeline import (
    METRIC_NAMES, connect, initialize, ingest_file, verify,
)
from lakehouse_observability.preview import preview_file


def event(event_id="EVT-A", line_id="LIN-A", version=2, **overrides):
    payload = dict(schema_version=1, event_id=event_id, line_id=line_id,
                   order_id="ORD-DEMO", customer_id="CUS-DEMO", product_id="SKU-001",
                   event_time="2026-01-02T00:00:00Z",
                   order_created_at="2026-01-01T00:00:00Z",
                   source_version=version, channel="app", region="SE", status="paid",
                   quantity=2, unit_price_cents=100, discount_cents=10)
    return {**payload, **overrides}


def line(payload):
    return canonical_json(payload).encode("utf-8") + b"\n"


class TestPreview(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db = self.root / "warehouse.sqlite"
        self.conn = connect(self.db)
        initialize(self.conn)
        self.original = self.root / "original.jsonl"
        self.original.write_bytes(line(event()))
        ingest_file(self.conn, self.original)

    def tearDown(self):
        self.conn.close()
        self.temp.cleanup()

    def batch(self, data, name="candidate.jsonl"):
        target = self.root / name
        target.write_bytes(data)
        return target

    def warehouse_state(self):
        tables = ["pipeline_run", "batch_manifest", "bronze_delivery", "quarantine",
                  "event_registry", "silver_version", "silver_current",
                  "fact_order_line", "mart_daily_channel_region"]
        return {t: [tuple(r) for r in self.conn.execute(f"SELECT * FROM {t} ORDER BY rowid")]
                for t in tables}

    def test_projected_metrics_match_actual_ingest_without_writing_source(self):
        stale = event("EVT-STALE", version=1, event_time="2026-01-01T12:00:00Z")
        valid = event("EVT-NEW", line_id="LIN-B")
        alias = event("EVT-ALIAS")
        malformed = {**event("EVT-REJECT"), "quantity": -1, "private_field_name": "private-value"}
        conflict = event("EVT-A", quantity=3)
        data = (line(event()) + line(alias) + line(stale) + line(valid) +
                line(malformed) + line(conflict) + b"\xff\n")
        p = self.batch(data, "private-file-name.jsonl")
        old_state = self.warehouse_state()
        old_main = self.db.read_bytes()
        wal = self.db.with_name(self.db.name + "-wal")
        old_wal = wal.read_bytes()
        projected = preview_file(self.db, p, 0.02)
        self.assertEqual(self.warehouse_state(), old_state)
        self.assertEqual(self.db.read_bytes(), old_main)
        self.assertEqual(wal.read_bytes(), old_wal)
        self.assertEqual(projected["mode"], "preview")
        self.assertFalse(projected["source_write_performed"])
        self.assertTrue(projected["projection_reconciliation_passed"])
        self.assertEqual(projected["input_sha256"], sha256(data).hexdigest())
        self.assertEqual(projected["projected_status"], "warning")
        self.assertEqual(projected["input_rows"], 7)
        self.assertEqual(projected["projected_metrics"], dict(zip(
            METRIC_NAMES, (7, 2, 1, 1, 1, 1, 1, 3, 1)
        )))
        self.assertEqual(projected["quarantine_reason_rows"], {
            "discount_exceeds_line_gross": 1, "event_id_payload_conflict": 1, "invalid_utf8": 1,
            "out_of_range:quantity": 1, "unknown_field": 1,
        })
        self.assertEqual(projected["snapshot_before"]["current_lines"], 1)
        self.assertEqual(projected["projection_after"]["current_lines"], 2)
        serialized = json.dumps(projected)
        for private in ("private_field_name", "private-value", "private-file-name", "EVT-A"):
            self.assertNotIn(private, serialized)
        # Apply is the existing explicitly separate operation. The projected
        # metrics agree with the actual ingest when nothing intervenes.
        applied = ingest_file(self.conn, p, 0.02)
        self.assertEqual(projected["projected_metrics"], {k: applied[k] for k in METRIC_NAMES})
        self.assertEqual(verify(self.conn), [])

    def test_replay_is_projected_skip_and_does_not_add_audit(self):
        before = self.warehouse_state()
        result = preview_file(self.db, self.original)
        self.assertEqual(result["projected_status"], "skipped")
        self.assertTrue(result["exact_replay"])
        self.assertEqual(result["input_rows"], 1)
        self.assertEqual(result["projected_metrics"]["read_rows"], 0)
        self.assertIsNone(result["projected_quarantine_rate"])
        self.assertEqual(result["snapshot_before"], result["projection_after"])
        self.assertEqual(result["quarantine_reason_rows"], {})
        self.assertEqual(self.warehouse_state(), before)

    def test_mixed_line_endings_and_nonterminating_last_record(self):
        first = canonical_json(event("EVT-X", line_id="LIN-X")).encode()
        second = canonical_json(event("EVT-Y", line_id="LIN-Y")).encode()
        p = self.batch(first + b"\r\n" + b"{}\r" + second)
        result = preview_file(self.db, p)
        self.assertEqual(result["input_rows"], 3)
        self.assertEqual(result["projected_metrics"]["read_rows"], 3)
        self.assertEqual(result["projected_metrics"]["quarantined"], 1)

    def test_concurrent_committed_writer_does_not_change_preview_snapshot(self):
        from lakehouse_observability.pipeline import _ingest_payload
        new = self.batch(line(event("EVT-WRITER", line_id="LIN-WRITER")), "writer.jsonl")
        candidate = self.batch(line(event("EVT-CANDIDATE", line_id="LIN-CANDIDATE")))
        def write_after_copy(clone, name, data, budget):
            ingest_file(self.conn, new)
            return _ingest_payload(clone, name, data, budget)
        with patch("lakehouse_observability.preview._ingest_payload", side_effect=write_after_copy):
            result = preview_file(self.db, candidate)
        self.assertEqual(result["snapshot_before"]["current_lines"], 1)
        self.assertEqual(result["projection_after"]["current_lines"], 2)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM fact_order_line").fetchone()[0], 2)
        self.assertIsNone(self.conn.execute(
            "SELECT 1 FROM event_registry WHERE event_id='EVT-CANDIDATE'").fetchone())
        self.assertEqual(verify(self.conn), [])

    def test_size_row_and_db_caps_refuse_without_applying(self):
        before = self.warehouse_state()
        p = self.batch(b"{}\n{}\r\n{}\r{}")
        with patch("lakehouse_observability.preview.MAX_BATCH_BYTES", 5):
            with self.assertRaisesRegex(ValueError, "exceeds .* bytes"):
                preview_file(self.db, p)
        with patch("lakehouse_observability.preview.MAX_BATCH_ROWS", 3):
            with self.assertRaisesRegex(ValueError, "exceeds .* rows"):
                preview_file(self.db, p)
        with patch("lakehouse_observability.preview.MAX_WAREHOUSE_BYTES", 10):
            with self.assertRaisesRegex(ValueError, "warehouse exceeds"):
                preview_file(self.db, p)
        self.assertEqual(self.warehouse_state(), before)

    def test_regular_file_validation_missing_directory_fifo_and_empty(self):
        before = self.warehouse_state()
        directory = self.root / "directory.jsonl"
        directory.mkdir()
        with self.assertRaisesRegex(ValueError, "regular file"):
            preview_file(self.db, directory)
        with self.assertRaisesRegex(ValueError, "could not be opened"):
            preview_file(self.db, self.root / "missing.jsonl")
        with self.assertRaisesRegex(ValueError, "empty"):
            preview_file(self.db, self.batch(b"", "empty.jsonl"))
        with self.assertRaisesRegex(ValueError, ".jsonl"):
            preview_file(self.db, self.batch(b"{}", "other.csv"))
        if hasattr(os, "mkfifo"):
            fifo = self.root / "fifo.jsonl"
            os.mkfifo(fifo)
            with self.assertRaisesRegex(ValueError, "regular file"):
                preview_file(self.db, fifo)
        with self.assertRaisesRegex(ValueError, "existing warehouse"):
            preview_file(self.root / "missing.sqlite", self.original)
        self.assertFalse((self.root / "missing.sqlite").exists())
        with self.assertRaisesRegex(ValueError, "quality_budget"):
            preview_file(self.db, self.original, float("nan"))
        self.assertEqual(self.warehouse_state(), before)

    def test_corrupt_or_non_warehouse_database_refused(self):
        p = self.batch(line(event("EVT-NEW", line_id="LIN-B")))
        self.conn.execute("UPDATE mart_daily_channel_region SET booked_revenue_cents=0")
        self.conn.commit()
        before = self.warehouse_state()
        with self.assertRaisesRegex(ValueError, "warehouse reconciliation failed"):
            preview_file(self.db, p)
        self.assertEqual(self.warehouse_state(), before)
        other = self.root / "not.sqlite"
        other.write_bytes(b"not a database")
        with self.assertRaises(sqlite3.Error):
            preview_file(other, p)
        self.assertEqual(other.read_bytes(), b"not a database")

    def test_cli_projected_warning_strict_and_invalid_exit_codes(self):
        p = self.batch(b"{}\n")
        before = self.warehouse_state()
        command = [sys.executable, "-m", "lakehouse_observability", "preview",
                   "--db", str(self.db), "--batch", str(p)]
        for extra, expected in [([], 0), (["--strict"], 2)]:
            completed = subprocess.run(command + extra, capture_output=True, text=True)
            self.assertEqual(completed.returncode, expected, completed.stderr)
            self.assertEqual(json.loads(completed.stdout)["projected_status"], "warning")
        failed = subprocess.run(command + ["--quality-budget", "-1"], capture_output=True, text=True)
        self.assertEqual(failed.returncode, 1)
        self.assertIn("quality_budget", failed.stderr)
        self.assertEqual(self.warehouse_state(), before)


if __name__ == "__main__":
    unittest.main()
