"""Run the existing synthetic generator against an explicitly verified Azure SQL DB.

No provisioning. Every invocation checks Azure CLI resource properties before connecting.
"""
from __future__ import annotations
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import struct
import sys

from azure_guard import Target, verify_sql, verify_static, cli_json
from lakehouse_observability.contracts import canonical_json, digest, parse_json, validate
from lakehouse_observability.generator import generate
from lakehouse_observability.pipeline import connect as local_connect, initialize, ingest_directory
from lakehouse_observability.report import snapshot as local_snapshot

ROOT=Path(__file__).resolve().parent
MAX_INPUT_BYTES=5*1024**2
MAX_INPUT_ROWS=2500
STAGE_DDL="""CREATE TABLE #eventline_input(
 line_number int PRIMARY KEY,raw_bytes varbinary(max) NOT NULL,errors_json nvarchar(max),
 event_id varchar(80),full_hash char(64),semantic_hash char(64),line_id varchar(80),
 source_version int,order_id varchar(80),customer_id varchar(80),product_id varchar(80),
 event_time char(20),order_created_at char(20),channel varchar(15),region varchar(2),status varchar(12),
 quantity int,unit_price_cents bigint,discount_cents bigint)"""
FIELD_KEYS=("line_id","source_version","order_id","customer_id","product_id","event_time","order_created_at",
            "channel","region","status","quantity","unit_price_cents","discount_cents")


def stage_rows(payload):
    """Validate with original contract before passing typed rows to transactional T-SQL."""
    if len(payload)>MAX_INPUT_BYTES:
        raise ValueError("Input exceeds the demo 5 MiB cap; no partial submission")
    lines=payload.splitlines(keepends=True)
    if len(lines)>MAX_INPUT_ROWS:
        raise ValueError("Input exceeds 2,500-row demo limit")
    for i,raw in enumerate(lines,1):
        event=None
        try:
            event=parse_json(raw.decode("utf-8"))
            errors=validate(event)
        except UnicodeDecodeError:
            errors=["invalid_utf8"]
        except (ValueError,RecursionError):
            errors=["invalid_json"]
        e_id=event.get("event_id") if isinstance(event,dict) else None
        if not isinstance(e_id,str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}",e_id):
            e_id=None  # full invalid ID retained in raw bytes, never truncated
        if errors:
            yield (i,raw,canonical_json(errors),e_id,None,None,*([None]*len(FIELD_KEYS)))
        else:
            yield (i,raw,None,event["event_id"],digest(event),
                   digest({k:v for k,v in event.items() if k!="event_id"}),*(event[k] for k in FIELD_KEYS))


def _odbc_value(value):
    return "{"+value.replace("}","}}")+"}"


def connection(target):
    try:
        import pyodbc
    except ImportError as exc:
        raise RuntimeError("Install pyodbc and Microsoft ODBC Driver 18 for SQL Server") from exc
    # Avoid a persistent pooled session inhibiting idle auto-pause.
    pyodbc.pooling=False
    connstr=f"Driver={{ODBC Driver 18 for SQL Server}};Server=tcp:{target.server}.database.windows.net,1433;Database={target.database};Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;"
    mode=os.environ.get("AZURE_SQL_AUTH","entra")
    if mode=="entra":
        token=cli_json(["account","get-access-token","--subscription",target.subscription,"--resource","https://database.windows.net/"]).get("accessToken")
        if not isinstance(token,str) or not token:
            raise RuntimeError("No Microsoft Entra SQL access token")
        encoded=token.encode("utf-16-le")
        attrs={1256:struct.pack("<I",len(encoded))+encoded}
        db=pyodbc.connect(connstr,attrs_before=attrs,autocommit=True,timeout=30)
    elif mode=="sql":
        user=os.environ.get("AZURE_SQL_USERNAME","")
        password=os.environ.get("AZURE_SQL_PASSWORD","")
        if not user or not password:
            raise ValueError("SQL login requires environment-only username and password")
        db=pyodbc.connect(connstr+"UID="+_odbc_value(user)+";PWD="+_odbc_value(password),autocommit=True,timeout=30)
    else:
        raise ValueError("AZURE_SQL_AUTH must be entra or sql")
    db.timeout=60
    if db.cursor().execute("SELECT DB_NAME()").fetchone()[0].casefold()!=target.database.casefold():
        db.close()
        raise RuntimeError("Unexpected connected database")
    return db


def sql_batches(text):
    # Only standalone GO separators; no repetition count or sqlcmd directives.
    return [b.strip() for b in re.split(r"(?im)^\s*GO\s*$",text) if b.strip()]


def install(db):
    cursor=db.cursor()
    for script in sorted((ROOT/"sql").glob("*.sql")):
        for batch in sql_batches(script.read_text(encoding="utf-8")):
            cursor.execute(batch)
            while cursor.nextset():
                pass
    cursor.close()


def query(db, sql, params=()):
    cur=db.cursor()
    try:
        cur.execute(sql,params)
        names=[d[0] for d in cur.description]
        def normalize(x):
            if isinstance(x,datetime):
                return x.replace(tzinfo=timezone.utc).isoformat(timespec="milliseconds")
            return x
        return [dict(zip(names,(normalize(x) for x in row))) for row in cur]
    finally:
        cur.close()


def ingest(db,path):
    path=Path(path)
    if path.stat().st_size>MAX_INPUT_BYTES:
        raise ValueError("Input file exceeds 5 MiB demo cap")
    payload=path.read_bytes()
    records=list(stage_rows(payload))
    cur=db.cursor()
    try:
        cur.execute(STAGE_DDL)
        if records:
            # Small micro-batches: leave fast_executemany OFF for temp table portability.
            cur.executemany("INSERT #eventline_input VALUES ("+",".join("?"*(6+len(FIELD_KEYS)))+")",records)
        cur.execute("EXEC obs.ingest_batch @name=?,@sha=?,@byte_count=?,@budget=?",path.name,hashlib.sha256(payload).hexdigest(),len(payload),0.02)
        names=[d[0] for d in cur.description]
        result=dict(zip(names,cur.fetchone()))
        return {k:v.isoformat() if isinstance(v,datetime) else v for k,v in result.items()}
    finally:
        # Temporary table only, not a persistent Azure object.
        cur.execute("DROP TABLE IF EXISTS #eventline_input")
        cur.close()


def verified_issues(db):
    return [x["problem"] for x in query(db,"EXEC obs.verify_warehouse")]


def snapshot(db):
    counts=query(db,"""SELECT
    (SELECT COUNT_BIG(*) FROM bronze.delivery) bronze_deliveries,
    (SELECT COUNT_BIG(*) FROM silver.version_history) silver_versions,
    (SELECT COUNT_BIG(*) FROM bronze.quarantine) quarantined,
    (SELECT COUNT_BIG(*) FROM gold.fact_order_line) current_lines,
    (SELECT COUNT_BIG(*) FROM gold.mart_daily_channel_region) mart_groups,
    (SELECT COUNT_BIG(*) FROM obs.batch_manifest) committed_batches,
    (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='duplicate') duplicates,
    (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='stale') stale""")[0]
    totals=query(db,"""SELECT COUNT_BIG(DISTINCT order_id) distinct_orders,
     COALESCE(SUM(booked_revenue_cents),0) booked_revenue_cents,
     COALESCE(SUM(CAST(CASE WHEN status='delivered' THEN 1 ELSE 0 END AS bigint)),0) delivered_lines,
     COALESCE(SUM(CAST(CASE WHEN status='cancelled' THEN 1 ELSE 0 END AS bigint)),0) cancelled_lines
     FROM gold.fact_order_line""")[0]
    reasons=Counter()
    for row in query(db,"SELECT reasons_json FROM bronze.quarantine"):
        reasons.update(json.loads(row["reasons_json"]))
    issues=verified_issues(db)
    return {"dataset":"Synthetic Brazilian retail CDC events","currency":"BRL","backend":"Azure SQL Database",
            "counts":counts,"totals":totals,"quality_reasons":dict(reasons.most_common()),
            "status_breakdown":query(db,"SELECT status,COUNT_BIG(*) AS lines FROM gold.fact_order_line GROUP BY status ORDER BY lines DESC"),
            "category_breakdown":query(db,"SELECT p.category,COUNT_BIG(*) line_count,SUM(f.booked_revenue_cents) booked_revenue_cents FROM gold.fact_order_line f JOIN gold.dim_product p ON f.product_id=p.product_id GROUP BY p.category"),
            "runs":query(db,"SELECT * FROM obs.pipeline_run ORDER BY run_id"),
            "mart":query(db,"SELECT * FROM gold.mart_daily_channel_region ORDER BY date_key,channel,region"),
            "reconciliation":{"passed":not issues,"issues":issues}}


def public_report(data,out):
    if data["backend"]!="Azure SQL Database" or not data["reconciliation"]["passed"]:
        raise RuntimeError("Cannot release a report without verified Azure warehouse reconciliation")
    # Strictly synthetic PUBLIC summary; omit source names/hashes, raw data, line-level lineage,
    # server IDs, tokens and credentials. The report template needs only run counters and safe labels.
    run_fields=("status","read_rows","inserted_versions","exact_duplicates","semantic_duplicates","late_arrivals","stale_versions","quarantined","mart_groups_rebuilt","duration_ms")
    safe={k:data[k] for k in ("dataset","currency","backend","counts","totals","status_breakdown",
                              "category_breakdown","mart","reconciliation")}
    # Contract reason keys can include unknown source field names. Publish only fixed reason categories.
    reasons=Counter()
    for key,value in data["quality_reasons"].items():
        reasons[key.split(":",1)[0]]+=value
    safe["quality_reasons"]=dict(reasons)
    safe["runs"]=[{"batch_name":f"Run {i}",**{k:row[k] for k in run_fields}}
                  for i,row in enumerate(data["runs"],1)]
    # Limit release surface and prevent accidental existing directory contents from being uploaded.
    out=Path(out)
    if out.exists() and any(out.iterdir()):
        raise ValueError("Choose a new empty public site folder")
    out.mkdir(parents=True,exist_ok=True)
    template=(ROOT.parent/"src/lakehouse_observability/dashboard_template.html").read_text()
    template=template.replace("SQLite reference engine","Azure SQL Database warehouse")
    embedded=json.dumps(safe,ensure_ascii=False).replace("<","\\u003c").replace(">","\\u003e").replace("&","\\u0026")
    (out/"index.html").write_text(template.replace("/*__REPORT_DATA__*/",embedded),encoding="utf-8")
    return out


def compare_reference(data,reference):
    # Exact comparison of meaningful business/accounting state; no timestamps/runtime or row ordering assumptions.
    mismatches=[]
    for key in ("counts","totals"):
        if data[key]!=reference[key]:
            mismatches.append(key)
    def canonical_mart(rows):
        return sorted(rows,key=lambda r:(r["date_key"],r["channel"],r["region"]))
    if canonical_mart(data["mart"])!=canonical_mart(reference["mart"]):
        mismatches.append("all mart rows")
    def metrics(r):
        return tuple(r[k] for k in ("status","read_rows","inserted_versions","updated_lines","exact_duplicates",
                                    "semantic_duplicates","stale_versions","late_arrivals","quarantined","mart_groups_rebuilt"))
    if [metrics(r) for r in data["runs"]]!=[metrics(r) for r in reference["runs"]]:
        mismatches.append("per-batch disposition metrics")
    return mismatches


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="cmd",required=True)
    sub.add_parser("preflight",help="read-only free tier configuration verification")
    sub.add_parser("preflight-swa",help="read-only static Free SKU verification")
    sub.add_parser("init",help="install SQL objects in verified database")
    sub.add_parser("verify",help="reconcile current state and marts")
    smoke=sub.add_parser("smoke",help="one small synthetic end-to-end demo vs local reference")
    smoke.add_argument("--workspace",required=True)
    smoke.add_argument("--lines",type=int,default=100,choices=range(20,251),metavar="20..250")
    smoke.add_argument("--seed",type=int,default=42)
    smoke.add_argument("--public-site",required=True)
    args=parser.parse_args()
    db=None
    try:
        target=Target.from_env()
        if args.cmd=="preflight-swa":
            print(json.dumps(verify_static(target))); return 0
        status=verify_sql(target)
        if args.cmd=="preflight":
            print(json.dumps(status)); return 0
        db=connection(target)
        if args.cmd=="init":
            install(db); print("Schema installed and target verified.")
        elif args.cmd=="verify":
            issues=verified_issues(db); print(json.dumps({"passed":not issues,"issues":issues})); return int(bool(issues))
        elif args.cmd=="smoke":
            workspace=Path(args.workspace)
            if workspace.exists() and any(workspace.iterdir()):
                raise ValueError("Choose a new empty workspace")
            if Path(args.public_site).exists() and any(Path(args.public_site).iterdir()):
                raise ValueError("Choose a new empty public site")
            install(db)
            if query(db,"SELECT COUNT_BIG(*) n FROM obs.pipeline_run")[0]["n"]:
                raise ValueError("Smoke requires a fresh empty Eventline database; no automatic cleanup")
            generate(workspace/"input",lines=args.lines,seed=args.seed)
            local=local_connect(workspace/"reference.sqlite")
            try:
                initialize(local)
                ingest_directory(local,workspace/"input")
                ingest_directory(local,workspace/"input")
                reference=local_snapshot(local)
            finally:
                local.close()
            paths=sorted((workspace/"input").glob("*.jsonl"))
            for p in paths:
                ingest(db,p)
            before=snapshot(db)
            if not before["reconciliation"]["passed"]:
                raise RuntimeError("Initial cloud reconciliation failed")
            for p in paths:
                status=ingest(db,p)
                if status["status"]!="skipped":
                    raise RuntimeError("Replay failed idempotency")
            cloud=snapshot(db)
            issues=compare_reference(cloud,reference)
            if issues or not cloud["reconciliation"]["passed"] or before["mart"]!=cloud["mart"]:
                raise RuntimeError("Cloud/reference mismatch; no report published: "+str(issues))
            public_report(cloud,args.public_site)
            artifact=Path(args.public_site)/"index.html"
            (workspace/"public_receipt.json").write_text(json.dumps({
                "backend":"Azure SQL Database","reconciliation":True,"matches_local_reference":True,
                "synthetic":True,"sha256":hashlib.sha256(artifact.read_bytes()).hexdigest()
            },indent=2)+"\n")
            print(json.dumps({"reconciliation":True,"matches_local_reference":True,"counts":cloud["counts"],
                              "totals":cloud["totals"],"replays_skipped":len(paths),"public_site":args.public_site},indent=2))
        return 0
    except Exception as exc:
        # Do not print raw driver or CLI output: it may contain account/connection information.
        if isinstance(exc,(RuntimeError,ValueError,OSError)):
            print(f"Stopped: {exc}",file=sys.stderr)
        else:
            print(f"Stopped: {type(exc).__name__}; inspect locally without uploading secrets",file=sys.stderr)
        return 1
    finally:
        if db is not None:
            db.close()


if __name__=="__main__":
    raise SystemExit(main())
