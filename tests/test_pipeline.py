import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from lakehouse_observability.contracts import canonical_json, validate
from lakehouse_observability.generator import generate
from lakehouse_observability.pipeline import connect, initialize, ingest_file, ingest_directory, verify
from lakehouse_observability.report import build_report, snapshot


def event(version=1, **changes):
    result = dict(schema_version=1, event_id=f"EVT-1-{version}", line_id="LIN-1", order_id="ORD-1",
                  customer_id="CUS-1", product_id="SKU-001", source_version=version,
                  order_created_at="2026-01-01T12:00:00Z", event_time=f"2026-01-0{version}T12:00:00Z",
                  channel="web", region="SE", status="paid", quantity=2, unit_price_cents=5000, discount_cents=1000)
    result.update(changes)
    return result


class TestWarehouse(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.conn = connect(self.root/"warehouse.sqlite")
        initialize(self.conn)
        self.index = 0

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def batch(self, *items):
        self.index += 1
        p = self.root/f"{self.index:02d}.jsonl"
        with p.open("wb") as f:
            for item in items:
                f.write((canonical_json(item).encode("utf-8") if isinstance(item, dict) else
                         item.encode("utf-8") if isinstance(item, str) else item) + b"\n")
        return p

    def query1(self, sql):
        return self.conn.execute(sql).fetchone()[0]

    def test_initial_insert_and_replay(self):
        p = self.batch(event())
        first = ingest_file(self.conn, p)
        self.assertEqual((first["status"],first["inserted_versions"],first["updated_lines"]), ("ok",1,1))
        before = snapshot(self.conn)
        second = ingest_file(self.conn, p)
        self.assertEqual(second["status"], "skipped")
        after = snapshot(self.conn)
        self.assertEqual(before["counts"],after["counts"])
        self.assertEqual(before["mart"],after["mart"])
        self.assertEqual(self.query1("SELECT booked_revenue_cents FROM fact_order_line"),9000)
        self.assertEqual(verify(self.conn),[])

    def test_content_identity_independent_of_filename(self):
        a=self.batch(event())
        b=self.root/"copy.jsonl"
        b.write_bytes(a.read_bytes())
        self.assertEqual(ingest_file(self.conn,a)["status"],"ok")
        self.assertEqual(ingest_file(self.conn,b)["status"],"skipped")
        self.assertEqual(self.query1("SELECT COUNT(*) FROM batch_manifest"),1)

    def test_exact_duplicate_cross_batch(self):
        ingest_file(self.conn,self.batch(event()))
        repeated = ingest_file(self.conn,self.batch(event(),event(2)))
        self.assertEqual(repeated["exact_duplicates"],1)
        self.assertEqual(self.query1("SELECT COUNT(*) FROM silver_version"),2)
        self.assertEqual(self.query1("SELECT COUNT(*) FROM bronze_delivery"),3)

    def test_semantic_duplicate_alias(self):
        ingest_file(self.conn,self.batch(event()))
        alias=event(event_id="EVT-ALIAS")
        result=ingest_file(self.conn,self.batch(alias))
        self.assertEqual(result["semantic_duplicates"],1)
        repeated=ingest_file(self.conn,self.batch(alias,event(2)))
        self.assertEqual(repeated["exact_duplicates"],1)
        self.assertEqual(self.query1("SELECT COUNT(*) FROM silver_version"),2)

    def test_event_id_conflict_quarantined(self):
        ingest_file(self.conn,self.batch(event()))
        result=ingest_file(self.conn,self.batch(event(quantity=99)))
        self.assertEqual(result["quarantined"],1)
        self.assertEqual(result["status"],"warning")
        self.assertEqual(self.query1("SELECT quantity FROM fact_order_line"),2)
        self.assertIn("event_id_payload_conflict",self.query1("SELECT reasons_json FROM quarantine"))

    def test_source_version_conflict_quarantined(self):
        ingest_file(self.conn,self.batch(event()))
        result=ingest_file(self.conn,self.batch(event(event_id="EVT-OTHER",quantity=3)))
        self.assertEqual(result["quarantined"],1)
        self.assertIn("source_version_payload_conflict",self.query1("SELECT reasons_json FROM quarantine"))

    def test_identity_conflict_quarantined(self):
        ingest_file(self.conn,self.batch(event()))
        result=ingest_file(self.conn,self.batch(event(2,customer_id="CUS-2")))
        self.assertEqual(result["quarantined"],1)
        self.assertIn("line_identity_conflict",self.query1("SELECT reasons_json FROM quarantine"))
        self.assertEqual(self.query1("SELECT source_version FROM silver_current"),1)

    def test_late_stale_preserves_current(self):
        ingest_file(self.conn,self.batch(event(3,status="delivered")))
        result=ingest_file(self.conn,self.batch(event(1)))
        self.assertEqual((result["late_arrivals"],result["stale_versions"],result["updated_lines"]),(1,1,0))
        self.assertEqual(self.query1("SELECT source_version FROM silver_current"),3)
        self.assertEqual(self.query1("SELECT COUNT(*) FROM silver_version"),2)
        self.assertEqual(verify(self.conn),[])

    def test_late_higher_version_correction_applies(self):
        ingest_file(self.conn,self.batch(event(3,status="delivered")))
        result=ingest_file(self.conn,self.batch(event(4,event_time="2026-01-02T12:00:00Z",region="NE")))
        self.assertEqual((result["late_arrivals"],result["stale_versions"],result["updated_lines"]),(1,0,1))
        self.assertEqual(self.query1("SELECT region FROM fact_order_line"),"NE")

    def test_correction_rebuilds_old_and_new_groups(self):
        ingest_file(self.conn,self.batch(event()))
        result=ingest_file(self.conn,self.batch(event(2,region="NE",channel="app",discount_cents=1500)))
        self.assertEqual(result["mart_groups_rebuilt"],2)
        self.assertEqual(self.query1("SELECT COUNT(*) FROM mart_daily_channel_region"),1)
        self.assertEqual(self.query1("SELECT booked_revenue_cents FROM mart_daily_channel_region"),8500)
        self.assertEqual(verify(self.conn),[])

    def test_cancellation_removes_booked_revenue_not_line(self):
        ingest_file(self.conn,self.batch(event()))
        ingest_file(self.conn,self.batch(event(2,status="cancelled")))
        self.assertEqual(self.query1("SELECT booked_revenue_cents FROM fact_order_line"),0)
        self.assertEqual(self.query1("SELECT cancelled_lines FROM mart_daily_channel_region"),1)
        self.assertEqual(self.query1("SELECT line_count FROM mart_daily_channel_region"),1)

    def test_invalid_json_utf8_and_contract_quarantine(self):
        result=ingest_file(self.conn,self.batch('{"bad":', b'\xff', event(quantity=-1), event(status="fake"),
                                                event(discount_cents=999999),event(schema_version=2)))
        self.assertEqual(result["quarantined"],6)
        self.assertEqual(self.query1("SELECT COUNT(*) FROM silver_version"),0)
        self.assertEqual(self.query1("SELECT COUNT(*) FROM bronze_delivery"),6)
        self.assertEqual(verify(self.conn),[])

    def test_duplicate_json_keys_and_nonfinite_quarantine(self):
        result=ingest_file(self.conn,self.batch('{"event_id":"EVT-x","event_id":"EVT-y"}','{"x": NaN}'))
        self.assertEqual(result["quarantined"],2)

    def test_contract_validates_bool_unknown_fields_and_timestamps(self):
        self.assertIn("out_of_range:quantity",validate(event(quantity=True)))
        self.assertIn("unknown:other",validate(event(other=1)))
        self.assertIn("invalid:event_time",validate(event(event_time="2026-01-01 12:00:00")))
        self.assertIn("event_before_order",validate(event(event_time="2025-12-31T12:00:00Z")))

    def test_atomic_rollback_failure_then_retry(self):
        p=self.batch(event())
        with patch("lakehouse_observability.pipeline._gold_update",side_effect=RuntimeError("injected failure")):
            with self.assertRaises(RuntimeError):
                ingest_file(self.conn,p)
        self.assertEqual(self.query1("SELECT COUNT(*) FROM bronze_delivery"),0)
        self.assertEqual(self.query1("SELECT COUNT(*) FROM batch_manifest"),0)
        self.assertEqual(self.query1("SELECT status FROM pipeline_run"),"failed")
        self.assertEqual(ingest_file(self.conn,p)["status"],"ok")
        self.assertEqual(verify(self.conn),[])

    def test_verifier_detects_mart_corruption(self):
        ingest_file(self.conn,self.batch(event()))
        self.conn.execute("UPDATE mart_daily_channel_region SET booked_revenue_cents=0")
        self.conn.commit()
        self.assertTrue(any("mart" in issue for issue in verify(self.conn)))

    def test_empty_batch(self):
        result=ingest_file(self.conn,self.batch())
        self.assertEqual(result["read_rows"],0)
        self.assertEqual(verify(self.conn),[])

    def test_full_synthetic_demo(self):
        folder=self.root/"incoming"
        generate(folder,lines=250,seed=7)
        runs=ingest_directory(self.conn,folder)
        self.assertEqual(len(runs),4)
        self.assertGreater(sum(r["stale_versions"] for r in runs),0)
        self.assertGreater(sum(r["quarantined"] for r in runs),0)
        before=snapshot(self.conn)
        self.assertEqual(before["counts"]["current_lines"],250)
        self.assertTrue(before["reconciliation"]["passed"])
        self.assertTrue(all(r["status"]=="skipped" for r in ingest_directory(self.conn,folder)))
        after=snapshot(self.conn)
        self.assertEqual(before["counts"],after["counts"])
        self.assertEqual(before["mart"],after["mart"])
        out=self.root/"report"
        build_report(self.conn,out)
        self.assertIn("Lakehouse Observatory",(out/"dashboard.html").read_text())
        self.assertEqual(json.loads((out/"metrics.json").read_text())["counts"]["current_lines"],250)
        self.assertEqual(len((out/"lineage.csv").read_text().splitlines()),251)


if __name__ == "__main__":
    unittest.main()
