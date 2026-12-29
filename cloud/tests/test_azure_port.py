"""No Azure network, credentials or paid resource usage required."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from azure_guard import Target, sql_config_errors, verify_sql, verify_static
from azure_eventline import stage_rows, sql_batches, compare_reference, public_report, ROOT
from deploy_static import validate_release


def good_event(**updates):
    e={"schema_version":1,"event_id":"EVT-1","line_id":"LIN-1","order_id":"ORD-1","customer_id":"CUS-1",
       "product_id":"SKU-001","event_time":"2026-01-01T12:00:00Z","order_created_at":"2026-01-01T11:00:00Z",
       "source_version":1,"channel":"web","region":"SE","status":"paid","quantity":2,"unit_price_cents":100,"discount_cents":0}
    e.update(updates)
    return e


def blob(e):
    return (json.dumps(e)+"\n").encode()


class TestAzurePort(unittest.TestCase):
    def setUp(self):
        self.target=Target("12345678-1234-1234-1234-123456789012","rg-demo","eventline-demo","eventline")
        self.good={"id":self.target.id,"useFreeLimit":True,"freeLimitExhaustionBehavior":"AutoPause",
                   "sku":{"name":"GP_S_Gen5","tier":"GeneralPurpose"},"maxSizeBytes":32*1024**3,
                   "requestedBackupStorageRedundancy":"Local","status":"Online"}

    def test_good_sql_config_and_paused_db(self):
        self.assertEqual(sql_config_errors(self.good,self.target),[])
        self.assertEqual(sql_config_errors(dict(self.good,status="Paused"),self.target),[])

    def test_rejects_paid_or_unknown_config(self):
        for bad in (dict(self.good,useFreeLimit=False),dict(self.good,useFreeLimit="true"),
                    dict(self.good,freeLimitExhaustionBehavior="BillOverUsage"),dict(self.good,freeLimitExhaustionBehavior=None),
                    dict(self.good,id="some-other-resource"),dict(self.good,maxSizeBytes=33*1024**3),
                    dict(self.good,requestedBackupStorageRedundancy="Geo"),dict(self.good,status="Disabled"),
                    dict(self.good,sku={"name":"GP_Gen5","tier":"GeneralPurpose"})):
            self.assertTrue(sql_config_errors(bad,self.target))

    @patch("azure_guard.cli_json")
    def test_config_read_is_explicit_and_fail_closed(self,cli):
        cli.return_value=self.good
        self.assertTrue(verify_sql(self.target)["verified"])
        self.assertIn(self.target.subscription,cli.call_args.args[0])
        cli.return_value={}
        with self.assertRaises(RuntimeError):
            verify_sql(self.target)

    @patch.dict(os.environ,{"AZURE_STATIC_WEB_APP":"demo-site"})
    @patch("azure_guard.cli_json")
    def test_static_free_only(self,cli):
        cli.return_value={"id":self.target.swa_id,"sku":{"name":"Free"},"defaultHostname":"example.azurestaticapps.net"}
        self.assertTrue(verify_static(self.target)["verified"])
        cli.return_value={"id":self.target.swa_id,"sku":{"name":"Standard"}}
        with self.assertRaises(RuntimeError):
            verify_static(self.target)

    def test_typed_stage_and_semantic_alias(self):
        rows=list(stage_rows(blob(good_event())+blob(good_event(event_id="EVT-ALIAS"))))
        self.assertEqual(len(rows[0]),19)
        self.assertIsNone(rows[0][2])
        self.assertNotEqual(rows[0][4],rows[1][4])
        self.assertEqual(rows[0][5],rows[1][5])

    def test_quarantine_keeps_raw_bytes(self):
        payload=b'\xff\n'+b'{"broken":\n'+blob(good_event(quantity=-5))
        rows=list(stage_rows(payload))
        self.assertEqual(rows[0][1],b'\xff\n')
        self.assertEqual(json.loads(rows[0][2]),["invalid_utf8"])
        self.assertEqual(json.loads(rows[1][2]),["invalid_json"])
        self.assertIn("out_of_range:quantity",json.loads(rows[2][2]))
        self.assertIsNone(rows[2][6])

    def test_input_caps(self):
        with self.assertRaises(ValueError):
            list(stage_rows(b"x"* (5*1024**2+1)))
        with self.assertRaises(ValueError):
            list(stage_rows(b"x\n"*2501))

    def test_sql_batches_are_separated_and_no_provisioning(self):
        files=sorted((ROOT/"sql").glob("*.sql"))
        self.assertEqual(len(files),3)
        source="\n".join(p.read_text() for p in files)
        self.assertNotRegex(source.upper(),r"\bCREATE\s+DATABASE\b")
        self.assertIn("sp_getapplock",source)
        self.assertIn("ROLLBACK",source)
        self.assertTrue(any(x.startswith("CREATE OR ALTER VIEW") for x in sql_batches((ROOT/"sql"/"01_schema.sql").read_text())))

    def test_sql_discount_cross_column_check_is_table_constraint(self):
        # SQL Server rejects cross-column references from column-level CHECK.
        # Guard the shape independently of SQLite/mock execution; Azure portal
        # smoke remains authoritative for actual T-SQL compilation.
        s=(ROOT/"sql"/"01_schema.sql").read_text()
        self.assertRegex(s,r"discount_cents bigint NOT NULL,\s*CONSTRAINT CK_version_history_discount CHECK\(discount_cents>=0 AND discount_cents<=quantity\*unit_price_cents\)")
        self.assertNotRegex(s,r"discount_cents bigint NOT NULL CHECK\([^\n]*quantity")
 
    def test_compare_reference_detects_data_drift(self):
        d={"counts":{"current_lines":1},"totals":{"booked_revenue_cents":100},
           "mart":[{"date_key":"2026-01-01","channel":"web","region":"SE","line_count":1}],"runs":[]}
        self.assertEqual(compare_reference(d,d),[])
        self.assertEqual(compare_reference(dict(d,counts={"current_lines":2}),d),["counts"])

    def test_report_redaction_and_release_receipt(self):
        data={"dataset":"Synthetic","currency":"BRL","backend":"Azure SQL Database",
              "counts":{},"totals":{},"status_breakdown":[],"category_breakdown":[],"mart":[],
              "reconciliation":{"passed":True,"issues":[]},"quality_reasons":{"unknown:sensitiveField":1},
              "runs":[dict(batch_name="private_secret_filename.jsonl",sha256="secret",**{k:0 for k in (
                  "read_rows","inserted_versions","exact_duplicates","semantic_duplicates","late_arrivals",
                  "stale_versions","quarantined","mart_groups_rebuilt","duration_ms")},status="ok")]}
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            site=public_report(data,root/"site")
            content=(site/"index.html").read_bytes()
            self.assertNotIn(b"private_secret_filename",content)
            self.assertNotIn(b"sensitiveField",content)
            self.assertIn(b"Azure SQL Database warehouse",content)
            receipt=root/"receipt.json"
            receipt.write_text(json.dumps({"backend":"Azure SQL Database","reconciliation":True,
              "matches_local_reference":True,"synthetic":True,"sha256":hashlib.sha256(content).hexdigest()}))
            self.assertEqual(validate_release(site,receipt),site.resolve())
            (site/"unexpected.txt").write_text("extra")
            with self.assertRaises(ValueError):
                validate_release(site,receipt)


if __name__=="__main__":
    unittest.main()
