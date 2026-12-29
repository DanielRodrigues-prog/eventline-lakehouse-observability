"""Pipeline entry point. Use PYTHONPATH=src python -m lakehouse_observability."""
import argparse
import json
from pathlib import Path
import sqlite3
import sys

from .generator import generate
from .pipeline import QUALITY_BUDGET, connect, initialize, ingest_directory, verify
from .report import build_report, export_parquet
from .preview import preview_file


def _print(obj):
    print(json.dumps(obj, indent=2, ensure_ascii=False))


def _open(db):
    conn = connect(db)
    initialize(conn)
    return conn


def main(argv=None):
    parser = argparse.ArgumentParser(prog="lakehouse", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    synth = sub.add_parser("generate", help="generate deterministic, synthetic JSONL batches")
    synth.add_argument("--output", required=True)
    synth.add_argument("--lines", type=int, default=6000)
    synth.add_argument("--seed", type=int, default=42)
    ingest = sub.add_parser("ingest", help="process JSONL files in lexical order")
    ingest.add_argument("--incoming", required=True)
    ingest.add_argument("--db", required=True)
    ingest.add_argument("--quality-budget", type=float, default=QUALITY_BUDGET)
    ingest.add_argument("--strict", action="store_true", help="exit 2 if a committed batch exceeds budget")
    preview = sub.add_parser("preview", help="dry-run one bounded JSONL batch without applying it")
    preview.add_argument("--batch", required=True, help="single JSONL input file")
    preview.add_argument("--db", required=True, help="existing SQLite warehouse")
    preview.add_argument("--quality-budget", type=float, default=QUALITY_BUDGET)
    preview.add_argument("--strict", action="store_true", help="exit 2 on projected quality warning")
    report = sub.add_parser("report", help="generate self-contained HTML, JSON and CSV")
    report.add_argument("--db", required=True)
    report.add_argument("--out", required=True)
    verify_parser = sub.add_parser("verify", help="reconcile current facts and marts against history")
    verify_parser.add_argument("--db", required=True)
    export = sub.add_parser("export-parquet", help="optional multi-layer Parquet snapshots")
    export.add_argument("--db", required=True)
    export.add_argument("--out", required=True)
    demo = sub.add_parser("demo", help="generate, ingest, replay, verify and report")
    demo.add_argument("--workspace", default="workspace")
    demo.add_argument("--lines", type=int, default=6000)
    demo.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)
    conn = None
    try:
        if args.command == "generate":
            _print({"generated": generate(args.output, args.lines, args.seed)})
        elif args.command == "ingest":
            conn = _open(args.db)
            runs = ingest_directory(conn, args.incoming, args.quality_budget)
            _print({"runs": runs})
            if args.strict and any(r["status"] == "warning" for r in runs):
                return 2
        elif args.command == "preview":
            result = preview_file(args.db, args.batch, args.quality_budget)
            _print(result)
            return 2 if args.strict and result["projected_status"] == "warning" else 0
        elif args.command in ("report", "verify", "export-parquet"):
            if not Path(args.db).is_file():
                raise ValueError("database does not exist; run ingest first")
            conn = connect(args.db, readonly=True)
            if args.command == "report":
                summary = build_report(conn, args.out)
                _print(summary)
                return int(not summary["reconciliation_passed"])
            elif args.command == "export-parquet":
                _print({"exports": export_parquet(conn, args.out)})
            else:
                problems = verify(conn)
                _print({"reconciliation_passed": not problems, "issues": problems})
                return int(bool(problems))
        elif args.command == "demo":
            workspace = Path(args.workspace)
            if workspace.exists() and any(workspace.iterdir()):
                raise ValueError("demo requires a new empty workspace; no automatic deletion or mixing with existing data")
            incoming = workspace/"incoming"
            generated = generate(incoming, args.lines, args.seed)
            conn = _open(workspace/"lakehouse.sqlite")
            runs = ingest_directory(conn, incoming)
            replay = ingest_directory(conn, incoming)
            totals = build_report(conn, workspace/"report")
            _print({"generated": generated, "initial_status": [r["status"] for r in runs],
                    "replay_status": [r["status"] for r in replay], "summary": totals,
                    "dashboard": str(workspace/"report"/"dashboard.html")})
            return int(not totals["reconciliation_passed"] or not all(r["status"]=="skipped" for r in replay))
    except (ValueError, OSError, RuntimeError, sqlite3.Error) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    finally:
        if conn is not None:
            conn.close()
    return 0
