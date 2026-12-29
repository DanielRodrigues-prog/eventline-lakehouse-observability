"""Local Azure staging acceptance checks; no Azure calls or SQL execution."""
import json
import unittest
from azure_eventline import stage_rows
from lakehouse_observability.contracts import canonical_json

class TestCloudQAContract(unittest.TestCase):
    def test_invalid_unicode_and_nonfinite_number_are_quarantined_not_aborted(self):
        valid=dict(schema_version=1,event_id="EVT-GOOD",line_id="LIN-GOOD",
                   order_id="ORD-1",customer_id="CUS-1",product_id="SKU-001",
                   event_time="2026-01-01T00:00:01Z",order_created_at="2026-01-01T00:00:00Z",
                   source_version=1,channel="app",region="SE",status="paid",
                   quantity=1,unit_price_cents=100,discount_cents=0)
        invalid=canonical_json(valid).replace("EVT-GOOD","EVT-\\ud800").encode()
        valid_raw=canonical_json(valid).encode()
        raw=invalid+b"\n"+b'{"x":1e999}\n'+valid_raw
        staged=list(stage_rows(raw))
        self.assertEqual(len(staged),3)
        self.assertEqual(json.loads(staged[0][2]),["invalid_json"])
        self.assertEqual(json.loads(staged[1][2]),["invalid_json"])
        self.assertEqual(staged[0][1],invalid+b"\n")
        self.assertIsNone(staged[2][2])
        self.assertIsNotNone(staged[2][4])
