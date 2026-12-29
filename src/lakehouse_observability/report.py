"""Offline, self-contained dashboard and machine-readable reconciled metrics."""
from collections import Counter
from pathlib import Path
import csv
import json

from .pipeline import verify, consistent_read


def rows(conn, sql):
    return [dict(r) for r in conn.execute(sql)]


def snapshot(conn):
    with consistent_read(conn):
        return _snapshot(conn)


def _snapshot(conn):
    counts = {key: conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] for key, table in
              (("bronze_deliveries", "bronze_delivery"), ("silver_versions", "silver_version"),
               ("quarantined", "quarantine"), ("current_lines", "fact_order_line"),
               ("mart_groups", "mart_daily_channel_region"), ("committed_batches", "batch_manifest"))}
    counts.update(dict(conn.execute("""
      SELECT COALESCE(SUM(CASE WHEN disposition='duplicate' THEN 1 ELSE 0 END),0) AS duplicates,
             COALESCE(SUM(CASE WHEN disposition='stale' THEN 1 ELSE 0 END),0) AS stale
      FROM bronze_delivery
    """).fetchone()))
    totals = dict(conn.execute("""
      SELECT COUNT(DISTINCT order_id) AS distinct_orders,
             COALESCE(SUM(booked_revenue_cents),0) AS booked_revenue_cents,
             COALESCE(SUM(CASE WHEN status='delivered' THEN 1 ELSE 0 END),0) AS delivered_lines,
             COALESCE(SUM(CASE WHEN status='cancelled' THEN 1 ELSE 0 END),0) AS cancelled_lines
      FROM fact_order_line
    """).fetchone())
    reasons = Counter()
    reasons_by_run = {}
    for row in conn.execute("""SELECT m.run_id,q.reasons_json
                               FROM quarantine q JOIN bronze_delivery b USING(bronze_id)
                               JOIN batch_manifest m USING(batch_id)"""):
        labels = json.loads(row["reasons_json"])
        reasons.update(labels)
        reasons_by_run.setdefault(row["run_id"],Counter()).update(labels)
    runs = rows(conn, "SELECT * FROM pipeline_run ORDER BY run_id")
    for run in runs:
        run["quality_reasons"] = dict(reasons_by_run.get(run["run_id"],Counter()).most_common())
    marts = rows(conn, "SELECT * FROM mart_daily_channel_region ORDER BY date_key,channel,region")
    statuses = rows(conn, "SELECT status,COUNT(*) AS lines FROM fact_order_line GROUP BY status ORDER BY lines DESC")
    category = rows(conn, """
      SELECT p.category, COUNT(*) AS line_count,SUM(f.booked_revenue_cents) AS booked_revenue_cents
      FROM fact_order_line f JOIN dim_product p USING(product_id)
      GROUP BY p.category ORDER BY booked_revenue_cents DESC
    """)
    return {
        "dataset": "Synthetic Brazilian retail CDC events",
        "currency": "BRL",
        "counts": counts,
        "totals": totals,
        "quality_reasons": dict(reasons.most_common()),
        "status_breakdown": statuses,
        "category_breakdown": category,
        "runs": runs,
        "mart": marts,
        "reconciliation": {"passed": not (problems := verify(conn)), "issues": problems},
    }


def write_csv(conn, path, query):
    cursor = conn.execute(query)
    with path.open("w", encoding="utf-8", newline="") as target:
        writer = csv.writer(target)
        writer.writerow([d[0] for d in cursor.description])
        writer.writerows(cursor)


def build_report(conn, out):
    with consistent_read(conn):
        return _build_report(conn, out)


def _build_report(conn, out):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    data = snapshot(conn)
    (out / "metrics.json").write_text(json.dumps(data, ensure_ascii=False, indent=2)+"\n", encoding="utf-8")
    template = Path(__file__).with_name("dashboard_template.html").read_text(encoding="utf-8")
    # Script data must never be able to escape into markup, even from file names.
    embedded = json.dumps(data, ensure_ascii=False).replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")
    (out / "dashboard.html").write_text(template.replace("/*__REPORT_DATA__*/", embedded), encoding="utf-8")
    write_csv(conn, out / "daily_mart.csv", "SELECT * FROM mart_daily_channel_region ORDER BY date_key,channel,region")
    write_csv(conn, out / "lineage.csv", "SELECT * FROM v_lineage ORDER BY line_id")
    return {**data["counts"], **data["totals"], "reconciliation_passed": data["reconciliation"]["passed"]}


def export_parquet(conn, directory):
    """Optional interoperable snapshots for Spark/Databricks; no Delta transaction log."""
    with consistent_read(conn):
        return _export_parquet(conn, directory)


def _export_parquet(conn, directory):
    problems=verify(conn)
    if problems:
        raise ValueError("Parquet export refused: warehouse reconciliation failed: "+", ".join(problems))
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError("Parquet export needs optional dependency pyarrow") from exc
    out = Path(directory)
    exported = []
    for layer, tables in {
        "bronze": ["bronze_delivery", "quarantine", "batch_manifest"],
        "silver": ["silver_version", "v_silver_current"],
        "gold": ["dim_product", "dim_channel", "dim_region", "dim_date",
                 "fact_order_line", "mart_daily_channel_region"],
        "observability": ["pipeline_run", "v_lineage"],
    }.items():
        (out/layer).mkdir(parents=True, exist_ok=True)
        for table in tables:
            source = rows(conn, f"SELECT * FROM {table}")
            # SQLite's declared affinity is stable for tables and these direct views.
            # Explicit Arrow types preserve schema even for empty/all-null snapshots.
            affinity = {"INTEGER": pa.int64(), "TEXT": pa.string(), "BLOB": pa.binary(),
                        "REAL": pa.float64()}
            schema = pa.schema([(d["name"], affinity[d["type"].upper()])
                                for d in conn.execute(f"PRAGMA table_info({table})")])
            arrow_table = pa.Table.from_pylist(source, schema=schema)
            target = out/layer/f"{table}.parquet"
            pq.write_table(arrow_table, target, compression="snappy")
            exported.append({"table": table, "rows": len(source), "path": str(target)})
    return exported
