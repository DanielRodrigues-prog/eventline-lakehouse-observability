"""Independent preview liveness and input-schema trust boundary regression checks."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import sqlite3
from lakehouse_observability.generator import generate
from lakehouse_observability.pipeline import connect,initialize,ingest_file,verify
from lakehouse_observability.preview import preview_file

class TestPreviewSafety(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.root=Path(self.temp.name)
        generate(self.root/"input",lines=20)
        self.db=self.root/"warehouse"
        self.conn=connect(self.db)
        initialize(self.conn)
        ingest_file(self.conn,self.root/"input/01_initial.jsonl")
        self.candidate=self.root/"input/02_updates.jsonl"
    def tearDown(self):
        self.conn.close();self.temp.cleanup()

    def test_altered_recursive_view_fails_before_execution(self):
        self.conn.execute("DROP VIEW v_silver_current")
        self.conn.execute("CREATE VIEW v_silver_current AS WITH RECURSIVE spin(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM spin) SELECT v.* FROM silver_version v CROSS JOIN spin")
        self.conn.commit()
        before=self.db.read_bytes()
        with self.assertRaisesRegex(ValueError,"unexpected warehouse schema"):
            preview_file(self.db,self.candidate)
        self.assertEqual(self.db.read_bytes(),before)

    def test_foreign_trigger_refused_without_running_or_mutating_source(self):
        self.conn.execute("CREATE TRIGGER unrelated BEFORE INSERT ON bronze_delivery BEGIN SELECT RAISE(ABORT,'SECRET-TRIGGER'); END")
        self.conn.commit()
        old=self.conn.execute("SELECT COUNT(*) FROM bronze_delivery").fetchone()[0]
        with self.assertRaisesRegex(ValueError,"unexpected warehouse schema") as caught:
            preview_file(self.db,self.candidate)
        self.assertNotIn("SECRET",str(caught.exception))
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM bronze_delivery").fetchone()[0],old)

    def test_sql_deadline_interrupts_processing_after_backup(self):
        def expensive_query(clone):
            clone.execute("WITH RECURSIVE spin(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM spin) SELECT SUM(x) FROM spin").fetchone()
            return []
        before=self.conn.execute("SELECT COUNT(*) FROM pipeline_run").fetchone()[0]
        with patch("lakehouse_observability.preview.PROCESS_TIMEOUT_SECONDS",0.03),patch("lakehouse_observability.preview.verify",side_effect=expensive_query):
            with self.assertRaisesRegex(RuntimeError,"processing deadline"):
                preview_file(self.db,self.candidate)
        self.assertEqual(self.conn.execute("SELECT COUNT(*) FROM pipeline_run").fetchone()[0],before)
        self.assertEqual(verify(self.conn),[])

if __name__=="__main__":unittest.main()
