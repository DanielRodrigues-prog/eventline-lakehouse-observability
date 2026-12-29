"""Generate bounded portal-ready T-SQL only; no network, credentials, or Azure calls."""
from __future__ import annotations

from collections import Counter

import hashlib
import json
from pathlib import Path
import re
import sqlite3
import sys
from tempfile import TemporaryDirectory

OUT = Path(__file__).resolve().parent
PROJECT = OUT.parent.parent
sys.path[:0] = [str(PROJECT / "src"), str(PROJECT / "cloud")]

from azure_eventline import STAGE_DDL, FIELD_KEYS, sql_batches, stage_rows
from lakehouse_observability.generator import generate
from lakehouse_observability.pipeline import connect, initialize, ingest_file, verify, METRIC_NAMES
from lakehouse_observability.report import snapshot

# Exact source fixture size. User-facing amounts are synthetic integer centavos.
LINES = 20
SEED = 42
SQL = PROJECT / "cloud/sql"
GUARD = """SET NOCOUNT ON;
SET XACT_ABORT ON;
IF DB_NAME() IN ('master','tempdb','model','msdb') THROW 51000,'Refusing a system database',1;
"""
DATA_GUARD = """IF OBJECT_ID('obs.ingest_batch','P') IS NULL OR OBJECT_ID('obs.verify_warehouse','P') IS NULL
 THROW 51100,'Install Eventline schema in the approved dedicated demo database first',1;
"""
COLS = (
    "line_number","raw_bytes","errors_json","event_id","full_hash","semantic_hash",*FIELD_KEYS
)


def lit(value, unicode=True):
    if value is None:
        return "NULL"
    if isinstance(value, bytes):
        return "0x" + value.hex()
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, int):
        return str(value)
    if not isinstance(value, str):
        raise TypeError(type(value))
    return ("N" if unicode else "") + "'" + value.replace("'", "''") + "'"


def row_values(row):
    return "(" + ",".join(lit(x) for x in row) + ")"


def write(name, content):
    data = content.rstrip() + "\n"
    if re.search(r"(?im)^\s*GO\s*$", data):
        raise ValueError(f"GO found in {name}")
    if len(data.encode("utf-8")) > 100_000:
        raise ValueError(f"Query too large: {name} ({len(data.encode('utf-8'))} bytes)")
    (OUT / name).write_text(data, encoding="utf-8")


def install_script():
    source_batches = []
    for p in sorted(SQL.glob("*.sql")):
        source_batches.extend(sql_batches(p.read_text(encoding="utf-8")))
    # A single query can invoke each GO-separated source batch via its own dynamic
    # batch, satisfying CREATE/ALTER VIEW/PROCEDURE's first-command constraint.
    # Refuse existing Eventline business data or run history before any DDL.
    safe = [
        GUARD,
        "IF OBJECT_ID('obs.pipeline_run','U') IS NOT NULL EXEC sys.sp_executesql N'IF EXISTS(SELECT 1 FROM obs.pipeline_run) THROW 51101,''Database already has Eventline run history; do not reset it'',1;';",
    ]
    for table in (
        "obs.batch_manifest","bronze.delivery","bronze.quarantine","silver.event_registry",
        "silver.version_history","silver.current_version","gold.fact_order_line","gold.mart_daily_channel_region",
    ):
        safe.append(f"IF OBJECT_ID('{table}','U') IS NOT NULL EXEC sys.sp_executesql "
                    + lit(f"IF EXISTS(SELECT 1 FROM {table}) THROW 51102,'Database already contains Eventline data',1;") + ";")
    safe.append("BEGIN TRY")
    safe.extend("EXEC sys.sp_executesql " + lit(b.strip()) + ";" for b in source_batches)
    safe.append("EXEC sys.sp_executesql " + lit(
        "SELECT DB_NAME() AS connected_database, "
        "CASE WHEN OBJECT_ID('obs.ingest_batch','P') IS NOT NULL AND OBJECT_ID('obs.verify_warehouse','P') IS NOT NULL "
        "AND (SELECT COUNT(*) FROM gold.dim_product)=50 THEN 'SCHEMA INSTALLED' ELSE 'CHECK FAILED' END AS installation_status;"
    ) + ";")
    safe.append("END TRY\nBEGIN CATCH\n THROW;\nEND CATCH;")
    return "\n\n".join(safe)


def run_check(expected, run_var):
    items = {"batch_name": expected["batch_name"], "sha256": expected["sha256"], "status": expected["status"]}
    items.update({k: expected[k] for k in METRIC_NAMES})
    checks = " AND ".join(f"{k}={lit(v)}" for k, v in items.items())
    return f"""IF NOT EXISTS(SELECT 1 FROM obs.pipeline_run WHERE run_id>{run_var} AND {checks})
 THROW 51106,'Projected run did not match exact local metrics; stop and inspect',1;
IF (SELECT COUNT(*) FROM obs.pipeline_run WHERE run_id>{run_var})<>1
 THROW 51107,'Unexpected number of new run rows; stop and inspect',1;"""


def stage_step(batch, expected, prior_shas, prior_runs, *, replay=False, suffix):
    p, payload, staged = batch
    sha = hashlib.sha256(payload).hexdigest()
    assert expected["sha256"] == sha
    n = len(staged)
    rows = ",\n".join(row_values(r) for r in staged)
    previous = f"\nIF (SELECT COUNT_BIG(*) FROM obs.batch_manifest)<>{len(prior_shas)} THROW 51103,'Unexpected manifest state; do not rerun or reset',1;"
    for h in prior_shas:
        previous += f"\nIF NOT EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256='{h}') THROW 51104,'Required earlier synthetic batch not present',1;"
    previous += f"\nIF (SELECT COUNT_BIG(*) FROM obs.pipeline_run)<>{prior_runs} THROW 51105,'Unexpected run history; inspect prior partial run',1;"
    if replay:
        previous += f"\nIF NOT EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256='{sha}') THROW 51108,'Exact replay source missing',1;"
    else:
        previous += f"\nIF EXISTS(SELECT 1 FROM obs.batch_manifest WHERE sha256='{sha}') THROW 51109,'Batch already committed; stop and inspect',1;"
    # Use uniquely named variables for concatenating multiple independent steps
    # in a single portal query. Step order is checked against local expected run.
    before = "@before" + suffix
    acc = "@payload" + suffix
    index = "@i" + suffix
    size = "@size" + suffix
    output = [
        previous,
        f"DECLARE {before} bigint=COALESCE((SELECT MAX(run_id) FROM obs.pipeline_run),0);",
        "DROP TABLE IF EXISTS #eventline_input;",  # session-local only
        STAGE_DDL + ";",
        "INSERT #eventline_input (" + ",".join(COLS) + ") VALUES\n" + rows + ";",
        f"IF (SELECT COUNT(*) FROM #eventline_input)<>{n} THROW 51110,'Stage row count mismatch',1;",
        f"DECLARE {acc} varbinary(max)=0x,{index} int=1,{size} bigint={len(payload)};",
        f"WHILE {index}<={n} BEGIN\n SELECT {acc}={acc}+raw_bytes FROM #eventline_input WHERE line_number={index};\n SET {index}+=1;\nEND;",
        f"IF DATALENGTH({acc})<>{size} OR LOWER(CONVERT(varchar(64),HASHBYTES('SHA2_256',{acc}),2))<>'{sha}'",
        " THROW 51111,'Stage bytes/hash differ from the independently generated JSONL',1;",
        f"EXEC obs.ingest_batch @name={lit(p.name)},@sha='{sha}',@byte_count={len(payload)},@budget=0.02;",
        run_check(expected, before),
        f"IF (SELECT COUNT(*) FROM obs.batch_manifest)<>{len(prior_shas) + (not replay)} THROW 51112,'Manifest count mismatch after execution',1;",
        "DROP TABLE #eventline_input;",
    ]
    return "\n".join(output)


def expected_table(name, columns, rows):
    """Declare local expected values; no real SQL connections or credentials."""
    var = "@" + name
    spec = ",".join(f"{col} {typ}" for col, typ in columns)
    data = f"DECLARE {var} TABLE({spec});\n"
    if rows:
        for start in range(0, len(rows), 500):
            data += f"INSERT {var} VALUES\n" + ",\n".join(row_values(r) for r in rows[start:start+500]) + ";\n"
    return data


def compare_table(name, actual, code, msg):
    return (f"IF EXISTS(SELECT * FROM @{name} EXCEPT {actual}) OR EXISTS({actual} EXCEPT SELECT * FROM @{name})\n"
            f" THROW {code},'{msg}',1;\n")


COUNT_QUERY = """SELECT
 (SELECT COUNT_BIG(*) FROM bronze.delivery),
 (SELECT COUNT_BIG(*) FROM silver.version_history),
 (SELECT COUNT_BIG(*) FROM bronze.quarantine),
 (SELECT COUNT_BIG(*) FROM gold.fact_order_line),
 (SELECT COUNT_BIG(*) FROM gold.mart_daily_channel_region),
 (SELECT COUNT_BIG(*) FROM obs.batch_manifest),
 (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='duplicate'),
 (SELECT COUNT_BIG(*) FROM bronze.delivery WHERE disposition='stale')"""
TOTAL_QUERY = """SELECT COUNT_BIG(DISTINCT order_id),COALESCE(SUM(booked_revenue_cents),0),
 COALESCE(SUM(CAST(CASE WHEN status='delivered' THEN 1 ELSE 0 END AS bigint)),0),
 COALESCE(SUM(CAST(CASE WHEN status='cancelled' THEN 1 ELSE 0 END AS bigint)),0)
 FROM gold.fact_order_line"""


def verification_script(local, ref, batches):
    # Existing independent verify procedure, then exact SQLite reference checks.
    chunks = [GUARD, DATA_GUARD,
              "DECLARE @issues TABLE(problem varchar(100));\nINSERT @issues EXEC obs.verify_warehouse;\nIF EXISTS(SELECT 1 FROM @issues) THROW 51200,'Azure reconciliation procedure returned one or more issues',1;"]
    count_keys = ["bronze_deliveries","silver_versions","quarantined","current_lines","mart_groups","committed_batches","duplicates","stale"]
    total_keys = ["distinct_orders","booked_revenue_cents","delivered_lines","cancelled_lines"]
    for name, keys, query, code in (("expected_counts", count_keys, COUNT_QUERY, 51201),
                                    ("expected_totals", total_keys, TOTAL_QUERY, 51202)):
        values = [ref["counts" if name.endswith("counts") else "totals"][k] for k in keys]
        chunks.append(expected_table(name, [(k, "bigint") for k in keys], [values]))
        chunks.append(compare_table(name, query, code, f"Cloud {name} differ from SQLite reference"))
    mart_cols = ("date_key","channel","region","line_count","distinct_orders","booked_lines","fulfilled_lines",
                 "cancelled_lines","booked_units","booked_revenue_cents")
    chunks.append(expected_table("expected_mart", [(k,{"date_key":"char(10)","channel":"varchar(15)","region":"varchar(2)"}.get(k,"bigint")) for k in mart_cols],
                                 [[r[k] for k in mart_cols] for r in ref["mart"]]))
    chunks.append(compare_table("expected_mart", "SELECT "+",".join(mart_cols)+" FROM gold.mart_daily_channel_region", 51203, "Cloud mart rows differ from SQLite reference"))

    run_cols=("batch_name","sha256","status",*METRIC_NAMES)
    run_types={"batch_name":"nvarchar(260)","sha256":"char(64)","status":"varchar(10)"}
    runs=ref["runs"]
    chunks.append(expected_table("expected_runs", [("seq","bigint")]+[(k,run_types.get(k,"bigint")) for k in run_cols],
                                 [[i]+[r[k] for k in run_cols] for i,r in enumerate(runs,1)]))
    chunks.append(compare_table("expected_runs", "SELECT ROW_NUMBER() OVER(ORDER BY run_id),"+",".join(run_cols)+" FROM obs.pipeline_run",
                               51204,"Cloud run and replay metrics differ from SQLite reference"))

    # Compare every current fact, every accepted historical payload hash and
    # immutable source position. Raw input bytes are separately hashed below.
    bin80="varchar(80) COLLATE Latin1_General_100_BIN2"
    fact_cols=("line_id","source_version","order_id","customer_id","product_id","date_key","channel","region","status",
               "quantity","gross_cents","discount_cents","booked_revenue_cents")
    fact_types={k:bin80 for k in ("line_id","order_id","customer_id","product_id")}
    fact_types.update({"date_key":"char(10)","channel":"varchar(15)","region":"varchar(2)","status":"varchar(12)"})
    facts=list(local.execute("SELECT "+",".join(fact_cols)+" FROM fact_order_line ORDER BY line_id"))
    chunks.append(expected_table("expected_facts", [(k,fact_types.get(k,"bigint")) for k in fact_cols], facts))
    chunks.append(compare_table("expected_facts","SELECT "+",".join(fact_cols)+" FROM gold.fact_order_line",51205,"Cloud current facts differ from SQLite reference"))

    registry=list(local.execute("""SELECT r.event_id,r.payload_hash,m.sha256,b.line_number
        FROM event_registry r JOIN bronze_delivery b USING(bronze_id) JOIN batch_manifest m USING(batch_id)
        ORDER BY r.event_id"""))
    registry_cols=[("event_id",bin80),("payload_hash","char(64)"),("source_sha","char(64)"),("line_number","int")]
    chunks.append(expected_table("expected_registry",registry_cols,registry))
    chunks.append(compare_table("expected_registry","SELECT r.event_id,r.payload_hash,m.sha256,b.line_number FROM silver.event_registry r JOIN bronze.delivery b ON r.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id",51206,"Cloud event registry differs from SQLite reference"))
    silver=list(local.execute("""SELECT v.line_id,v.source_version,v.event_id,v.payload_hash,m.sha256,b.line_number
        FROM silver_version v JOIN bronze_delivery b USING(bronze_id) JOIN batch_manifest m USING(batch_id)
        ORDER BY v.line_id,v.source_version"""))
    chunks.append(expected_table("expected_silver",[("line_id",bin80),("source_version","int"),("event_id",bin80),
      ("payload_hash","char(64)"),("source_sha","char(64)"),("line_number","int")],silver))
    chunks.append(compare_table("expected_silver","SELECT v.line_id,v.source_version,v.event_id,v.payload_hash,m.sha256,b.line_number FROM silver.version_history v JOIN bronze.delivery b ON v.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id",51207,"Cloud Silver hashes/lineage differ from SQLite reference"))

    quarantine=list(local.execute("""SELECT m.sha256,b.line_number,q.reasons_json
      FROM quarantine q JOIN bronze_delivery b USING(bronze_id) JOIN batch_manifest m USING(batch_id)
      ORDER BY m.sha256,b.line_number"""))
    chunks.append(expected_table("expected_quarantine",[("source_sha","char(64)"),("line_number","int"),("reasons_json","nvarchar(max)")],quarantine))
    chunks.append(compare_table("expected_quarantine","SELECT m.sha256,b.line_number,q.reasons_json FROM bronze.quarantine q JOIN bronze.delivery b ON q.bronze_id=b.bronze_id JOIN obs.batch_manifest m ON b.batch_id=m.batch_id",51208,"Cloud quarantine reasons differ from SQLite reference"))

    # Manifest raw bytes reconstruction, all deliveries including duplicates and quarantined:
    # same file hash and length, same physical ordering, no reliance on business totals.
    expected_batches=[(hashlib.sha256(payload).hexdigest(),len(payload),len(staged)) for _,payload,staged in batches]
    chunks.append(expected_table("expected_batches",[("sha256","char(64)"),("byte_count","bigint"),("row_count","int")],expected_batches))
    chunks.append("""IF EXISTS(SELECT e.sha256,e.byte_count,e.row_count FROM @expected_batches e
 EXCEPT SELECT m.sha256,m.[bytes],COUNT(b.bronze_id) FROM obs.batch_manifest m LEFT JOIN bronze.delivery b ON b.batch_id=m.batch_id GROUP BY m.sha256,m.[bytes])
 OR EXISTS(SELECT m.sha256,m.[bytes],COUNT(b.bronze_id) FROM obs.batch_manifest m LEFT JOIN bronze.delivery b ON b.batch_id=m.batch_id GROUP BY m.sha256,m.[bytes]
 EXCEPT SELECT e.sha256,e.byte_count,e.row_count FROM @expected_batches e)
 THROW 51209,'Cloud raw manifest row/byte counts differ from fixture',1;
DECLARE @batch bigint,@sha char(64),@n int,@bytes bigint,@i int,@raw varbinary(max),@acc varbinary(max);
DECLARE manifest_cursor CURSOR LOCAL FAST_FORWARD FOR
 SELECT m.batch_id,m.sha256,e.row_count,e.byte_count FROM obs.batch_manifest m JOIN @expected_batches e ON m.sha256=e.sha256;
OPEN manifest_cursor;
FETCH NEXT FROM manifest_cursor INTO @batch,@sha,@n,@bytes;
WHILE @@FETCH_STATUS=0
BEGIN
 SET @acc=0x; SET @i=1;
 WHILE @i<=@n BEGIN
   SET @raw=NULL;
   SELECT @raw=raw_bytes FROM bronze.delivery WHERE batch_id=@batch AND line_number=@i;
   IF @raw IS NULL THROW 51210,'Cloud raw source line missing',1;
   SET @acc=@acc+@raw; SET @i+=1;
 END;
 IF DATALENGTH(@acc)<>@bytes OR LOWER(CONVERT(varchar(64),HASHBYTES('SHA2_256',@acc),2))<>@sha
   THROW 51211,'Cloud original file bytes do not reconstruct to fixture hash',1;
 FETCH NEXT FROM manifest_cursor INTO @batch,@sha,@n,@bytes;
END;
CLOSE manifest_cursor; DEALLOCATE manifest_cursor;""")
    # A single final result row in portal Query Editor; all checks above must
    # pass before this exact visible message is returned.
    final_metrics=",\n".join(
        f"(SELECT {k} FROM @expected_counts) AS {k}" for k in count_keys
    )+",\n"+",\n".join(f"(SELECT {k} FROM @expected_totals) AS {k}" for k in total_keys)
    chunks.append("SELECT 'PASS: Azure and SQLite fixture reconcile' AS verification_status, DB_NAME() AS connected_database,\n"
                  +final_metrics+",\n(SELECT COUNT(*) FROM obs.pipeline_run WHERE status='skipped') AS exact_replays_skipped,\n"
                  "(SELECT COUNT(*) FROM @issues) AS reconciliation_issues;")
    return "\n\n".join(chunks)


def main():
    write("01_install.sql", install_script())
    with TemporaryDirectory(prefix="eventline-portal-fixture-") as tmp:
        tmp=Path(tmp)
        generate(tmp/"input",LINES,SEED)
        conn=connect(tmp/"reference.sqlite")
        try:
            initialize(conn)
            batches=[]
            runs=[]
            for p in sorted((tmp/"input").glob("*.jsonl")):
                payload=p.read_bytes()
                staged=list(stage_rows(payload))
                assert len(staged)==len(payload.splitlines(keepends=True))
                assert b"".join(r[1] for r in staged)==payload
                batches.append((p,payload,staged))
                runs.append(ingest_file(conn,p))
            before=snapshot(conn)
            replay=[ingest_file(conn,p) for p,_,_ in batches]
            assert all(r["status"]=="skipped" for r in replay)
            assert not verify(conn)
            ref=snapshot(conn)
            assert before["mart"]==ref["mart"]
            previous=[]
            parts=[]
            for i,(batch,run) in enumerate(zip(batches,runs),1):
                part=stage_step(batch,run,previous,i-1,replay=False,suffix=f"I{i}")
                write(f"02_batch_{i}.sql",GUARD+DATA_GUARD+"\n"+part)
                parts.append(part)
                previous.append(run["sha256"])
            write("02_all_batches.sql",GUARD+DATA_GUARD+"\nBEGIN TRY\n"+"\n\n".join("EXEC sys.sp_executesql " + lit(p) + ";" for p in parts)+"\nEND TRY\nBEGIN CATCH\n THROW;\nEND CATCH;")
            # Replay combined; each stage contains the same validated rows and exact bytes.
            parts=[]
            for i,(batch,run) in enumerate(zip(batches,replay),1):
                part=stage_step(batch,run,previous,4+i-1,replay=True,suffix=f"R{i}")
                write(f"03_replay_{i}.sql",GUARD+DATA_GUARD+"\n"+part)
                parts.append(part)
            write("03_all_replays.sql",GUARD+DATA_GUARD+"\nBEGIN TRY\n"+"\n\n".join("EXEC sys.sp_executesql " + lit(p) + ";" for p in parts)+"\nEND TRY\nBEGIN CATCH\n THROW;\nEND CATCH;")
            write("04_verify.sql",verification_script(conn,ref,batches))
            # Safe aggregate fixture reference only. Raw data generated and used in
            # the bundle is entirely synthetic, never a customer/employer record.
            expected={
              "fixture":{"lines":LINES,"seed":SEED,"batch_count":len(batches)},
              "counts":ref["counts"],"totals":ref["totals"],"quality_reasons":ref["quality_reasons"],
              "replays_skipped":len(replay),
              "initial_runs":[{k:r[k] for k in ("batch_name","sha256","status",*METRIC_NAMES)} for r in runs],
              "reconciliation":ref["reconciliation"],
              "source_files":[{"name":p.name,"sha256":hashlib.sha256(payload).hexdigest(),"bytes":len(payload),"rows":len(staged)} for p,payload,staged in batches],
            }
            (OUT/"expected_reference.json").write_text(json.dumps(expected,indent=2)+"\n",encoding="utf-8")
            # Independent safe SQLite reference used ONLY for comparison.
            # Never render or publish this file as actual Azure output.
            reasons=Counter()
            for key,value in ref["quality_reasons"].items():
                reasons[key.split(":",1)[0]]+=value
            aggregate={k:ref[k] for k in ("dataset","currency","counts","totals",
                "status_breakdown","category_breakdown","mart","reconciliation")}
            aggregate["reference_engine"]="SQLite local expected values only"
            aggregate["quality_reasons"]=dict(reasons)
            aggregate["runs"]=[{"batch_name":f"Run {i}",**{k:r[k] for k in ("status",*METRIC_NAMES)}}
                               for i,r in enumerate(ref["runs"],1)]
            (OUT/"expected_public_aggregate.json").write_text(json.dumps(aggregate,indent=2)+"\n",encoding="utf-8")
        finally:
            conn.close()
    print(json.dumps({p.name:p.stat().st_size for p in sorted(OUT.glob("*.sql"))},indent=2))


if __name__=="__main__":
    main()
