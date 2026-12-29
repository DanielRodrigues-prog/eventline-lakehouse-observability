"""Render ONLY owner-observed live Azure portal aggregate export after exact parity."""
from __future__ import annotations
import argparse
import csv
from hashlib import sha256
import io
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parent
PROJECT=ROOT.parent.parent
sys.path[:0]=[str(PROJECT/"src"),str(PROJECT/"cloud")]
from azure_eventline import public_report
from lakehouse_observability.pipeline import METRIC_NAMES

EXPECTED=ROOT/"expected_public_aggregate.json"
MAX_INPUT_BYTES=256*1024
TOP_KEYS={"dataset","currency","backend","counts","totals","quality_reasons","status_breakdown",
          "category_breakdown","runs","mart","reconciliation"}
CHUNK_COLS={"part","total_parts","json_chunk"}


def _unique_object(items):
    data={}
    for k,v in items:
        if k in data:
            raise ValueError("Duplicate JSON object key in aggregate export")
        data[k]=v
    return data


def _invalid_constant(value):
    raise ValueError("Invalid nonfinite number in aggregate export")


def load_json(text):
    return json.loads(text, object_pairs_hook=_unique_object, parse_constant=_invalid_constant)


def _positive_int(value):
    if type(value) is int:
        n=value
    elif isinstance(value,str) and value.isascii() and value.isdigit():
        n=int(value)
    else:
        raise ValueError("Malformed chunk number")
    if not 1<=n<=100:
        raise ValueError("Chunk number outside expected small fixture limit")
    return n


def assemble(rows):
    if not isinstance(rows,list) or not rows:
        raise ValueError("Expected nonempty portal result rows")
    pieces={}
    n=None
    for row in rows:
        if not isinstance(row,dict) or set(row)!=CHUNK_COLS:
            raise ValueError("Portal rows must contain exactly part,total_parts,json_chunk")
        i=_positive_int(row["part"])
        total=_positive_int(row["total_parts"])
        piece=row["json_chunk"]
        if not isinstance(piece,str) or not piece.isascii():
            raise ValueError("Malformed aggregate JSON chunk")
        if n is None:
            n=total
        if n!=total or i>n or i in pieces:
            raise ValueError("Duplicate, invalid or inconsistent portal chunk")
        if (i<n and len(piece)!=800) or (i==n and not 1<=len(piece)<=800):
            raise ValueError("Portal chunk truncated or transformed; obtain exact export")
        pieces[i]=piece
    if set(pieces)!=set(range(1,n+1)):
        raise ValueError("Portal export is missing aggregate chunks")
    joined="".join(pieces[i] for i in range(1,n+1))
    return load_json(joined), joined


def parse_export(raw):
    if not raw or len(raw)>MAX_INPUT_BYTES:
        raise ValueError("Empty or oversized portal aggregate export")
    text=raw.decode("utf-8-sig")
    if text.lstrip().startswith(("{","[")):
        obj=load_json(text)
        if isinstance(obj,list):
            return assemble(obj)
        return obj,text
    # Standard Portal CSV download, or tab-separated copy with exact headers.
    first=text.splitlines()[0]
    reader=csv.DictReader(io.StringIO(text),delimiter="\t" if "\t" in first else ",")
    if len(reader.fieldnames or [])!=len(CHUNK_COLS) or set(reader.fieldnames or [])!=CHUNK_COLS:
        raise ValueError("CSV/TSV must have exact part,total_parts,json_chunk headers")
    return assemble(list(reader))


def _compare_types(actual, expected, label):
    """Equality without Python's bool/int conflation or extra unexpected keys."""
    if type(expected) is dict:
        if type(actual) is not dict or set(actual)!=set(expected):
            raise ValueError(f"Live {label} keys differ from the expected aggregate")
        for k in expected:
            _compare_types(actual[k],expected[k],label)
    elif type(expected) is list:
        if type(actual) is not list or len(actual)!=len(expected):
            raise ValueError(f"Live {label} row count differs from local reference")
        for a,e in zip(actual,expected):
            _compare_types(a,e,label)
    elif type(actual) is not type(expected) or actual!=expected:
        raise ValueError(f"Live {label} values differ from local reference")


def validate_snapshot(data,expected):
    if type(data) is not dict or set(data)!=TOP_KEYS:
        raise ValueError("Actual aggregate JSON top-level keys are unexpected or private")
    if data["backend"]!="Azure SQL Database" or type(data["backend"]) is not str:
        raise ValueError("Actual Azure backend marker missing")
    for key in ("dataset","currency","counts","totals","quality_reasons","reconciliation"):
        _compare_types(data[key],expected[key],key)
    for key,sort_keys in (("status_breakdown",("status",)),("category_breakdown",("category",)),
                          ("mart",("date_key","channel","region"))):
        def sorter(row):
            if type(row) is not dict or any(type(row.get(k)) is not str for k in sort_keys):
                raise ValueError(f"Invalid {key} aggregate row")
            return tuple(row[k] for k in sort_keys)
        if type(data[key]) is not list:
            raise ValueError(f"Unexpected {key} aggregate shape")
        _compare_types(sorted(data[key],key=sorter),sorted(expected[key],key=sorter),key)
    runs=data["runs"]
    if type(runs) is not list or len(runs)!=len(expected["runs"]):
        raise ValueError("Actual number of run/replay rows differs from local reference")
    run_keys={"batch_name","status",*METRIC_NAMES,"duration_ms"}
    for run,baseline in zip(runs,expected["runs"]):
        if type(run) is not dict or set(run)!=run_keys:
            raise ValueError("Unexpected run keys, potentially private metadata")
        duration=run["duration_ms"]
        if type(duration) is not int or duration<0:
            raise ValueError("Invalid live run duration")
        _compare_types({k:v for k,v in run.items() if k!="duration_ms"},baseline,"run/replay metrics")
    # Returns actual input unchanged. Do not rewrite a matching aggregate from SQLite.
    return data


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--actual-export",required=True,help="actual Portal CSV, TSV, or assembled JSON file")
    p.add_argument("--site",required=True,help="new empty public output directory")
    p.add_argument("--receipt",required=True,help="new receipt path outside public directory")
    p.add_argument("--confirmed-live-pass",action="store_true",
                   help="owner directly observed successful live 04_verify.sql and obtained this exact 05 export")
    args=p.parse_args()
    try:
        if not args.confirmed_live_pass:
            raise ValueError("Require actual live Azure verification PASS, not locally computed expected data")
        source=Path(args.actual_export)
        if not source.is_file() or source.is_symlink():
            raise ValueError("Select the actual existing regular portal export")
        if source.stat().st_size>MAX_INPUT_BYTES:
            raise ValueError("Oversized portal export")
        raw=source.read_bytes()
        data,joined=parse_export(raw)
        expected=load_json(EXPECTED.read_text(encoding="utf-8"))
        validate_snapshot(data,expected)
        site=Path(args.site)
        receipt=Path(args.receipt)
        if site.is_symlink() or (site.exists() and (not site.is_dir() or any(site.iterdir()))):
            raise ValueError("Choose a new empty nonsymlink web directory")
        if receipt.exists() or receipt.is_symlink() or receipt.resolve().is_relative_to(site.resolve()):
            raise ValueError("Choose a new receipt outside the public web directory")
        actual_out=public_report(data,site)
        artifact=actual_out/"index.html"
        proof={"backend":"Azure SQL Database","reconciliation":True,"matches_local_reference":True,
               "synthetic":True,"sha256":sha256(artifact.read_bytes()).hexdigest(),
               "actual_export_sha256":sha256(raw).hexdigest(),
               "actual_json_sha256":sha256(joined.encode("utf-8")).hexdigest(),
               "source":"Manually confirmed live Portal 04 PASS and exact 05 aggregate export"}
        receipt.parent.mkdir(parents=True,exist_ok=True)
        with receipt.open("x",encoding="utf-8") as f:
            json.dump(proof,f,indent=2)
            f.write("\n")
        print(json.dumps({"rendered_actual_export":True,"exact_reference_match":True,
                          "web_directory":str(actual_out),"receipt":str(receipt),"sha256":proof["sha256"]},indent=2))
        return 0
    except (ValueError,OSError,RuntimeError,UnicodeError,csv.Error) as exc:
        print("Stopped: "+str(exc),file=sys.stderr)
        return 1


if __name__=="__main__":
    raise SystemExit(main())
