"""Independent QA regression tests for malformed data, audit integrity and concurrency."""
import csv
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import patch
from contextlib import redirect_stderr, redirect_stdout
import io
from lakehouse_observability.contracts import canonical_json
from lakehouse_observability.generator import generate
from lakehouse_observability.pipeline import connect, initialize, ingest_file, verify
from lakehouse_observability import report
from lakehouse_observability.cli import main


def event(suffix="A"):
    return dict(schema_version=1,event_id=f"EVT-{suffix}",line_id=f"LIN-{suffix}",
                order_id="ORD-A",customer_id="CUS-A",product_id="SKU-001",
                source_version=1,order_created_at="2026-01-01T00:00:00Z",
                event_time="2026-01-01T00:00:01Z",channel="app",region="SE",
                status="paid",quantity=2,unit_price_cents=100,discount_cents=10)


class TestQARegression(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.root=Path(self.tmp.name)
        self.db=self.root/"warehouse.sqlite"
        self.conn=connect(self.db)
        initialize(self.conn)
        self.index=0

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def batch(self,*values):
        self.index+=1
        path=self.root/f"{self.index:02}.jsonl"
        path.write_bytes(b"".join((v if isinstance(v,bytes) else canonical_json(v).encode())+b"\n" for v in values))
        return path

    def test_invalid_unicode_and_overflow_quarantined_with_good_neighbours(self):
        invalid_id=event("BAD")
        invalid_id["event_id"]="EVT-\ud800"
        invalid_key=event("BAD-KEY")
        invalid_key["\ud8ff"]=3
        payload=(json.dumps(invalid_id).encode(),json.dumps(invalid_key).encode(),b'{"x":1e999}')
        path=self.batch(event("BEFORE"),*payload,event("AFTER"))
        run=ingest_file(self.conn,path)
        self.assertEqual((run["read_rows"],run["inserted_versions"],run["quarantined"]), (5,2,3))
        self.assertEqual(run["status"],"warning")
        rejected=list(self.conn.execute("SELECT b.raw_bytes FROM bronze_delivery b JOIN quarantine q USING(bronze_id) ORDER BY line_number"))
        self.assertEqual([r[0] for r in rejected],[x+b"\n" for x in payload])
        self.assertEqual(verify(self.conn),[])

    def test_raw_bytes_and_manifest_must_reconcile_even_same_length(self):
        ingest_file(self.conn,self.batch(event()))
        row=self.conn.execute("SELECT bronze_id,raw_bytes FROM bronze_delivery").fetchone()
        changed=row["raw_bytes"].replace(b'"quantity":2',b'"quantity":3')
        self.assertEqual(len(changed),len(row["raw_bytes"]))
        self.conn.execute("UPDATE bronze_delivery SET raw_bytes=?,raw_json=? WHERE bronze_id=?",
                          (changed,changed.decode(),row["bronze_id"]))
        self.conn.commit()
        issues=verify(self.conn)
        self.assertIn("manifest/raw delivery integrity mismatch",issues)
        self.assertIn("source payload/registry/silver mismatch",issues)

    def test_mixed_line_endings_raw_hash_is_reproducible(self):
        first=canonical_json(event("A")).encode()
        second=canonical_json(event("B")).encode()
        p=self.root/"mixed.jsonl"
        p.write_bytes(first+b"\r\n"+b"\xff\r\n"+second)
        run=ingest_file(self.conn,p)
        self.assertEqual((run["read_rows"],run["quarantined"],run["inserted_versions"]),(3,1,2))
        reconstructed=b"".join(r[0] for r in self.conn.execute("SELECT raw_bytes FROM bronze_delivery ORDER BY line_number"))
        self.assertEqual(reconstructed,p.read_bytes())
        self.assertEqual(verify(self.conn),[])

    def test_semantic_alias_registry_corruption_detected(self):
        ingest_file(self.conn,self.batch(event()))
        ingest_file(self.conn,self.batch(dict(event(),event_id="EVT-ALIAS")))
        self.conn.execute("DELETE FROM event_registry WHERE event_id='EVT-ALIAS'")
        self.conn.commit()
        self.assertIn("registry source mismatch",verify(self.conn))

    def test_duplicate_disposition_and_orphan_accepted_delivery_detected(self):
        ingest_file(self.conn,self.batch(event()))
        ingest_file(self.conn,self.batch(event(),event("B")))
        self.conn.execute("UPDATE bronze_delivery SET disposition='applied' WHERE disposition='duplicate'")
        self.conn.commit()
        issues=verify(self.conn)
        self.assertIn("batch row accounting",issues)
        self.assertIn("accepted delivery is missing a silver version",issues)

    def test_silver_and_gold_coordinated_corruption_detected(self):
        ingest_file(self.conn,self.batch(event()))
        self.conn.execute("UPDATE silver_version SET quantity=3")
        self.conn.execute("UPDATE fact_order_line SET quantity=3,gross_cents=300,booked_revenue_cents=290")
        self.conn.execute("UPDATE mart_daily_channel_region SET booked_units=3,booked_revenue_cents=290")
        self.conn.commit()
        issues=verify(self.conn)
        # Business layers reconcile, but immutable source truth does not.
        self.assertNotIn("gold fact mismatch",issues)
        self.assertNotIn("mart missing/mismatched row",issues)
        self.assertIn("source payload/registry/silver mismatch",issues)

    def test_concurrent_writer_does_not_split_report_snapshot(self):
        ingest_file(self.conn,self.batch(event()))
        next_batch=self.batch(event("B"))
        original=report.rows
        triggered=False
        writer=connect(self.db)
        try:
            def write_between_queries(conn,sql):
                nonlocal triggered
                if not triggered:
                    triggered=True
                    ingest_file(writer,next_batch)
                return original(conn,sql)
            out=self.root/"report"
            with patch.object(report,"rows",write_between_queries):
                report.build_report(self.conn,out)
            self.assertTrue(triggered)
            snapshot=json.loads((out/"metrics.json").read_text())
            self.assertTrue(snapshot["reconciliation"]["passed"])
            self.assertEqual(snapshot["counts"]["current_lines"],1)
            self.assertEqual(sum(x["line_count"] for x in snapshot["mart"]),1)
            self.assertEqual(len(snapshot["runs"]),1)
            with (out/"lineage.csv").open() as f:
                self.assertEqual(len(list(csv.DictReader(f))),1)
            with (out/"daily_mart.csv").open() as f:
                self.assertEqual(sum(int(x["line_count"]) for x in csv.DictReader(f)),1)
            self.assertEqual(report.snapshot(self.conn)["counts"]["current_lines"],2)
        finally:
            writer.close()

    def test_concurrent_identical_batch_commits_exactly_once(self):
        path=self.batch(event())
        barrier=threading.Barrier(2)
        def worker():
            c=connect(self.db)
            try:
                barrier.wait(timeout=5)
                return ingest_file(c,path)["status"]
            finally:c.close()
        with ThreadPoolExecutor(max_workers=2) as pool:
            a=pool.submit(worker);b=pool.submit(worker)
            self.assertCountEqual([a.result(timeout=10),b.result(timeout=10)],["ok","skipped"])
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM batch_manifest").fetchone()[0],1)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM fact_order_line").fetchone()[0],1)
        self.assertEqual(verify(self.conn),[])

    def test_read_only_verification_does_not_commit_caller_transaction(self):
        self.conn.execute("INSERT INTO dim_date VALUES ('2025-01-01')")
        self.assertTrue(self.conn.in_transaction)
        verify(self.conn)
        self.assertTrue(self.conn.in_transaction)
        self.conn.rollback()
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM dim_date").fetchone()[0],0)
        readonly=connect(self.db,readonly=True)
        try:
            self.assertEqual(verify(readonly),[])
            with self.assertRaises(sqlite3.OperationalError):
                readonly.execute("INSERT INTO dim_date VALUES ('2025-01-01')")
        finally:readonly.close()

    def test_report_exit_and_parquet_refuse_corrupt_warehouse(self):
        ingest_file(self.conn,self.batch(event()))
        self.conn.execute("UPDATE mart_daily_channel_region SET booked_revenue_cents=0")
        self.conn.commit()
        out=self.root/"report"
        with redirect_stdout(io.StringIO()),redirect_stderr(io.StringIO()):
            code=main(["report","--db",str(self.db),"--out",str(out)])
        self.assertEqual(code,1)
        self.assertFalse(json.loads((out/"metrics.json").read_text())["reconciliation"]["passed"])
        target=self.root/"parquet"
        with self.assertRaisesRegex(ValueError,"reconciliation failed"):
            report.export_parquet(self.conn,target)
        self.assertFalse(target.exists())

    def test_existing_input_directory_and_demo_workspace_not_overwritten(self):
        work=self.root/"demo"
        incoming=work/"incoming"
        incoming.mkdir(parents=True)
        preserved=incoming/"01_initial.jsonl"
        preserved.write_text("existing data")
        with self.assertRaisesRegex(ValueError,"new empty directory"):
            generate(incoming,lines=20)
        self.assertEqual(preserved.read_text(),"existing data")
        with redirect_stderr(io.StringIO()),redirect_stdout(io.StringIO()):
            rc=main(["demo","--workspace",str(work),"--lines","20"])
        self.assertEqual(rc,1)
        self.assertEqual(preserved.read_text(),"existing data")
        self.assertFalse((work/"lakehouse.sqlite").exists())


if __name__=="__main__":
    unittest.main()
