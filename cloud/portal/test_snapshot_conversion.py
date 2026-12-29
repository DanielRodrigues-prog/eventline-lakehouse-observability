"""Offline parser/validation tests only; no fake Azure output is rendered."""
import csv
import json
import io
from copy import deepcopy
import unittest
from render_actual_snapshot import EXPECTED,load_json,parse_export,validate_snapshot


def mocked_shape():
    """Shape-only local fixture; never saved or rendered as evidence."""
    expected=load_json(EXPECTED.read_text())
    data=deepcopy(expected)
    data.pop("reference_engine")
    data["backend"]="Azure SQL Database"
    for r in data["runs"]:
        r["duration_ms"]=0
    return expected,data


def chunk_csv(data, mutate=None):
    text=json.dumps(data,separators=(",",":"),ensure_ascii=True)
    chunks=[text[i:i+800] for i in range(0,len(text),800)]
    rows=[{"part":i,"total_parts":len(chunks),"json_chunk":x} for i,x in enumerate(chunks,1)]
    if mutate:
        mutate(rows)
    s=io.StringIO()
    writer=csv.DictWriter(s,fieldnames=["part","total_parts","json_chunk"])
    writer.writeheader()
    writer.writerows(rows)
    return s.getvalue().encode()


class TestPortalAggregate(unittest.TestCase):
    def test_chunk_csv_and_exact_scalar_validation(self):
        expected,mock=mocked_shape()
        data,joined=parse_export(chunk_csv(mock))
        self.assertEqual(validate_snapshot(data,expected),mock)
        self.assertEqual(json.loads(joined),mock)

    def test_missing_or_truncated_chunk_refused(self):
        _,mock=mocked_shape()
        for mutation in (lambda rows:rows.pop(1),lambda rows:rows[0].update(json_chunk=rows[0]["json_chunk"][:-1]),
                         lambda rows:rows[0].update(total_parts=1),lambda rows:rows.insert(1,rows[0])):
            with self.assertRaises(ValueError):
                parse_export(chunk_csv(mock,mutation))

    def test_wrong_values_redaction_extra_keys_and_nonexact_types_refused(self):
        expected,mock=mocked_shape()
        mutations=[
            lambda v:v["counts"].update(duplicates=999),
            lambda v:v["counts"].update(duplicates=True),
            lambda v:v["runs"][0].update(batch_name="private.jsonl"),
            lambda v:v["runs"][0].update(sha256="private"),
            lambda v:v["mart"][0].update(customer_id="private"),
            lambda v:v["reconciliation"].update(passed=False),
            lambda v:v.update(backend="SQLite"),
            lambda v:v.update(foo="private"),
            lambda v:v["runs"][0].update(duration_ms=-1),
        ]
        for mutate in mutations:
            data=deepcopy(mock)
            mutate(data)
            with self.assertRaises(ValueError):
                validate_snapshot(data,expected)

    def test_expected_reference_only_cannot_pass(self):
        expected=load_json(EXPECTED.read_text())
        with self.assertRaises(ValueError):
            validate_snapshot(expected,expected)


if __name__=="__main__":
    unittest.main()
