"""Atomic content-addressed micro-batches with versioned CDC and incremental marts."""
from __future__ import annotations
from datetime import datetime, timezone
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import sqlite3
import time

from .contracts import CHANNELS, PRODUCTS, canonical_json, digest, parse_json, validate
from .schema import DDL, GOLD_GROUP_QUERY

QUALITY_BUDGET = 0.02
REGION_NAMES = {"SE": "Southeast", "S": "South", "NE": "Northeast", "CO": "Central-West", "N": "North"}
METRIC_NAMES = ("read_rows", "inserted_versions", "updated_lines", "exact_duplicates",
                "semantic_duplicates", "stale_versions", "late_arrivals", "quarantined",
                "mart_groups_rebuilt")


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def connect(path, *, readonly=False):
    path = Path(path)
    if readonly:
        conn = sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True, timeout=30)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    if not readonly:
        conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


@contextmanager
def consistent_read(conn):
    """Keep multi-query reconciliation/exports on the same SQLite read snapshot.

    Reuse an existing caller transaction; never commit or roll back its work.
    """
    if conn.in_transaction:
        yield
        return
    conn.execute("BEGIN")
    try:
        yield
    except BaseException:
        conn.rollback()
        raise
    else:
        conn.commit()


def initialize(conn):
    conn.executescript(DDL)
    with conn:
        conn.executemany("INSERT OR IGNORE INTO dim_product VALUES (?,?)", PRODUCTS.items())
        conn.executemany("INSERT OR IGNORE INTO dim_channel VALUES (?)", [(x,) for x in CHANNELS])
        conn.executemany("INSERT OR IGNORE INTO dim_region VALUES (?,?)", REGION_NAMES.items())


def _insert_bronze(conn, batch_id, line_number, raw_bytes, disposition, event_id=None):
    raw = raw_bytes.decode("utf-8", errors="replace")
    return conn.execute(
        "INSERT INTO bronze_delivery(batch_id,line_number,raw_json,raw_bytes,disposition,event_id) VALUES (?,?,?,?,?,?)",
        (batch_id, line_number, raw, raw_bytes, disposition, event_id)).lastrowid


def _quarantine(conn, batch_id, line_number, raw, errors, event_id=None):
    bronze_id = _insert_bronze(conn, batch_id, line_number, raw, "quarantined", event_id)
    conn.execute("INSERT INTO quarantine VALUES (?,?,?)", (bronze_id, canonical_json(errors), now()))


def _gold_update(conn, line_ids):
    groups = set()
    for line_id in sorted(line_ids):
        old = conn.execute("SELECT date_key,channel,region FROM fact_order_line WHERE line_id=?", (line_id,)).fetchone()
        if old:
            groups.add(tuple(old))
        row = conn.execute("SELECT * FROM v_silver_current WHERE line_id=?", (line_id,)).fetchone()
        date_key = row["order_created_at"][:10]
        gross = row["quantity"] * row["unit_price_cents"]
        booked = gross - row["discount_cents"] if row["status"] in ("paid", "shipped", "delivered") else 0
        conn.execute("INSERT OR IGNORE INTO dim_date VALUES (?)", (date_key,))
        values = (line_id, row["source_version"], row["order_id"], row["customer_id"], row["product_id"],
                  date_key, row["channel"], row["region"], row["status"], row["quantity"],
                  gross, row["discount_cents"], booked)
        conn.execute("""
            INSERT INTO fact_order_line VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(line_id) DO UPDATE SET
              source_version=excluded.source_version,order_id=excluded.order_id,
              customer_id=excluded.customer_id,product_id=excluded.product_id,date_key=excluded.date_key,
              channel=excluded.channel,region=excluded.region,status=excluded.status,
              quantity=excluded.quantity,gross_cents=excluded.gross_cents,
              discount_cents=excluded.discount_cents,booked_revenue_cents=excluded.booked_revenue_cents
        """, values)
        groups.add((date_key, row["channel"], row["region"]))
    for group in sorted(groups):
        predicate = "WHERE date_key=? AND channel=? AND region=?"
        conn.execute(f"DELETE FROM mart_daily_channel_region {predicate}", group)
        conn.execute("INSERT INTO mart_daily_channel_region " + GOLD_GROUP_QUERY.format(where=predicate), group)
    return len(groups)


def ingest_file(conn, path, quality_budget=QUALITY_BUDGET):
    """Ingest one immutable input file.

    Content SHA-256 is the batch idempotency key. All bronze, silver, gold and audit
    changes commit atomically under BEGIN IMMEDIATE. A failed transaction gets an
    independent failed audit record; the content remains eligible for retry.
    """
    if not 0 <= quality_budget <= 1:
        raise ValueError("quality_budget must be within [0,1]")
    path = Path(path)
    return _ingest_payload(conn, path.name, path.read_bytes(), quality_budget)


def _ingest_payload(conn, batch_name, payload, quality_budget=QUALITY_BUDGET):
    """Shared transaction for file ingest and a bounded preview on a private clone."""
    if not 0 <= quality_budget <= 1:
        raise ValueError("quality_budget must be within [0,1]")
    sha = hashlib.sha256(payload).hexdigest()
    started = now()
    start = time.perf_counter()
    counts = dict.fromkeys(METRIC_NAMES, 0)
    conn.execute("BEGIN IMMEDIATE")
    try:
        previous = conn.execute("SELECT batch_id FROM batch_manifest WHERE sha256=?", (sha,)).fetchone()
        if previous:
            run_id = conn.execute("""
                INSERT INTO pipeline_run(batch_name,sha256,started_at,finished_at,status,duration_ms,note)
                VALUES (?,?,?,?,?,?,?)
            """, (batch_name, sha, started, now(), "skipped",
                  int((time.perf_counter()-start)*1000), f"content already committed as batch {previous['batch_id']}")).lastrowid
            conn.commit()
            return dict(conn.execute("SELECT * FROM pipeline_run WHERE run_id=?", (run_id,)).fetchone())
        watermark = conn.execute("SELECT MAX(event_time) FROM silver_version").fetchone()[0]
        run_id = conn.execute("""
            INSERT INTO pipeline_run(batch_name,sha256,started_at,finished_at,status)
            VALUES (?,?,?,?,?)
        """, (batch_name, sha, started, started, "ok")).lastrowid
        batch_id = conn.execute(
            "INSERT INTO batch_manifest(sha256,batch_name,bytes,processed_at,run_id) VALUES (?,?,?,?,?)",
            (sha, batch_name, len(payload), started, run_id)).lastrowid
        touched = set()
        max_event_time = None
        for row_no, raw in enumerate(payload.splitlines(keepends=True), 1):
            counts["read_rows"] += 1
            try:
                event = parse_json(raw.decode("utf-8"))
            except UnicodeDecodeError:
                _quarantine(conn, batch_id, row_no, raw, ["invalid_utf8"])
                counts["quarantined"] += 1
                continue
            except (ValueError, RecursionError):
                _quarantine(conn, batch_id, row_no, raw, ["invalid_json"])
                counts["quarantined"] += 1
                continue
            event_id = event.get("event_id") if isinstance(event, dict) and isinstance(event.get("event_id"), str) else None
            errors = validate(event)
            if errors:
                _quarantine(conn, batch_id, row_no, raw, errors, event_id)
                counts["quarantined"] += 1
                continue
            full_hash = digest(event)
            semantic_hash = digest({k: v for k, v in event.items() if k != "event_id"})
            previous_event = conn.execute("SELECT payload_hash FROM event_registry WHERE event_id=?", (event_id,)).fetchone()
            if previous_event:
                if full_hash == previous_event["payload_hash"]:
                    _insert_bronze(conn, batch_id, row_no, raw, "duplicate", event_id)
                    counts["exact_duplicates"] += 1
                else:
                    _quarantine(conn, batch_id, row_no, raw, ["event_id_payload_conflict"], event_id)
                    counts["quarantined"] += 1
                continue
            version = conn.execute("SELECT payload_hash FROM silver_version WHERE line_id=? AND source_version=?",
                                   (event["line_id"], event["source_version"])).fetchone()
            if version:
                if version["payload_hash"] == semantic_hash:
                    bronze_id = _insert_bronze(conn, batch_id, row_no, raw, "duplicate", event_id)
                    conn.execute("INSERT INTO event_registry VALUES (?,?,?)", (event_id, full_hash, bronze_id))
                    counts["semantic_duplicates"] += 1
                else:
                    _quarantine(conn, batch_id, row_no, raw, ["source_version_payload_conflict"], event_id)
                    counts["quarantined"] += 1
                continue
            current = conn.execute("SELECT * FROM v_silver_current WHERE line_id=?", (event["line_id"],)).fetchone()
            if current and any(current[k] != event[k] for k in ("order_id", "customer_id", "product_id")):
                _quarantine(conn, batch_id, row_no, raw, ["line_identity_conflict"], event_id)
                counts["quarantined"] += 1
                continue
            applied = current is None or event["source_version"] > current["source_version"]
            disposition = "applied" if applied else "stale"
            bronze_id = _insert_bronze(conn, batch_id, row_no, raw, disposition, event_id)
            conn.execute("INSERT INTO event_registry VALUES (?,?,?)", (event_id, full_hash, bronze_id))
            conn.execute("""
                INSERT INTO silver_version(line_id,source_version,payload_hash,event_id,bronze_id,
                    order_id,customer_id,product_id,event_time,order_created_at,channel,region,status,
                    quantity,unit_price_cents,discount_cents)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            """, (event["line_id"], event["source_version"], semantic_hash, event_id, bronze_id,
                  *(event[k] for k in ("order_id","customer_id","product_id","event_time","order_created_at",
                                       "channel","region","status","quantity","unit_price_cents","discount_cents"))))
            counts["inserted_versions"] += 1
            ts = event["event_time"]
            if watermark and ts < watermark:
                counts["late_arrivals"] += 1
            max_event_time = max(ts, max_event_time or ts)
            if applied:
                conn.execute("""INSERT INTO silver_current VALUES (?,?)
                    ON CONFLICT(line_id) DO UPDATE SET source_version=excluded.source_version""",
                    (event["line_id"], event["source_version"]))
                touched.add(event["line_id"])
            else:
                counts["stale_versions"] += 1
        counts["updated_lines"] = len(touched)
        counts["mart_groups_rebuilt"] = _gold_update(conn, touched)
        rate = counts["quarantined"] / counts["read_rows"] if counts["read_rows"] else 0.0
        status = "warning" if rate > quality_budget else "ok"
        note = f"quarantine rate {rate:.2%}; budget {quality_budget:.2%}"
        if max_event_time and watermark:
            max_event_time = max(max_event_time, watermark)
        elif watermark:
            max_event_time = watermark
        assignments = ",".join(f"{k}=?" for k in METRIC_NAMES)
        conn.execute(f"""UPDATE pipeline_run SET status=?,finished_at=?,duration_ms=?,max_event_time=?,note=?,{assignments}
            WHERE run_id=?""", (status, now(), int((time.perf_counter()-start)*1000), max_event_time, note,
                               *(counts[k] for k in METRIC_NAMES), run_id))
        conn.commit()
        return dict(conn.execute("SELECT * FROM pipeline_run WHERE run_id=?", (run_id,)).fetchone())
    except BaseException as exc:
        conn.rollback()
        # Deliberately retain only the exception type: raw source could be sensitive.
        if isinstance(exc, Exception):
            with conn:
                conn.execute("""INSERT INTO pipeline_run(batch_name,sha256,started_at,finished_at,status,duration_ms,note)
                    VALUES (?,?,?,?,?,?,?)""", (batch_name, sha, started, now(), "failed",
                                                int((time.perf_counter()-start)*1000), type(exc).__name__))
        raise


def ingest_directory(conn, incoming, quality_budget=QUALITY_BUDGET):
    paths = sorted(Path(incoming).glob("*.jsonl"))
    if not paths:
        raise ValueError(f"no JSONL files found in {incoming}")
    return [ingest_file(conn, path, quality_budget) for path in paths]


def verify(conn):
    """Read-only full reconciliation of key data and accounting invariants."""
    with consistent_read(conn):
        return _verify_snapshot(conn)


def _verify_snapshot(conn):
    problems = []
    def assert_empty(name, sql):
        if conn.execute(sql).fetchone() is not None:
            problems.append(name)
    assert_empty("foreign keys", "PRAGMA foreign_key_check")
    assert_empty("silver current is not max version", """
        SELECT v.line_id FROM silver_version v LEFT JOIN silver_current c ON c.line_id=v.line_id
        GROUP BY v.line_id HAVING c.source_version IS NULL OR MAX(v.source_version)<>c.source_version
    """)
    assert_empty("gold fact mismatch", """
      SELECT s.line_id FROM v_silver_current s LEFT JOIN fact_order_line f ON s.line_id=f.line_id
      WHERE f.line_id IS NULL OR f.source_version<>s.source_version OR f.order_id<>s.order_id
        OR f.customer_id<>s.customer_id OR f.product_id<>s.product_id OR f.date_key<>substr(s.order_created_at,1,10)
        OR f.channel<>s.channel OR f.region<>s.region OR f.status<>s.status OR f.quantity<>s.quantity
        OR f.gross_cents<>s.quantity*s.unit_price_cents OR f.discount_cents<>s.discount_cents
        OR f.booked_revenue_cents<>CASE WHEN s.status IN ('paid','shipped','delivered')
           THEN s.quantity*s.unit_price_cents-s.discount_cents ELSE 0 END
    """)
    assert_empty("orphan fact", "SELECT line_id FROM fact_order_line EXCEPT SELECT line_id FROM silver_current")
    expected = GOLD_GROUP_QUERY.format(where="")
    assert_empty("mart missing/mismatched row", expected + " EXCEPT SELECT " +
                 "date_key,channel,region,line_count,distinct_orders,booked_lines,fulfilled_lines,cancelled_lines,booked_units,booked_revenue_cents FROM mart_daily_channel_region")
    assert_empty("mart extra/mismatched row", "SELECT * FROM mart_daily_channel_region EXCEPT " + expected)
    assert_empty("quarantine disposition mismatch", """
        SELECT b.bronze_id FROM bronze_delivery b LEFT JOIN quarantine q USING(bronze_id)
        WHERE (b.disposition='quarantined')<>(q.bronze_id IS NOT NULL)
    """)
    assert_empty("batch row accounting", """
        SELECT m.batch_id FROM batch_manifest m JOIN pipeline_run r USING(run_id)
        LEFT JOIN bronze_delivery b USING(batch_id) GROUP BY m.batch_id
        HAVING COUNT(b.bronze_id)<>r.read_rows OR r.read_rows<>
          r.inserted_versions+r.exact_duplicates+r.semantic_duplicates+r.quarantined
        OR SUM(CASE WHEN b.disposition='stale' THEN 1 ELSE 0 END)<>r.stale_versions
        OR SUM(CASE WHEN b.disposition='quarantined' THEN 1 ELSE 0 END)<>r.quarantined
        OR SUM(CASE WHEN b.disposition='duplicate' THEN 1 ELSE 0 END)<>r.exact_duplicates+r.semantic_duplicates
        OR SUM(CASE WHEN b.disposition IN ('applied','stale') THEN 1 ELSE 0 END)<>r.inserted_versions
    """)
    assert_empty("silver version source mismatch", """
        SELECT v.line_id FROM silver_version v JOIN bronze_delivery b USING(bronze_id)
        WHERE b.disposition NOT IN ('applied','stale') OR b.event_id<>v.event_id
    """)
    assert_empty("lineage missing", "SELECT line_id FROM fact_order_line EXCEPT SELECT line_id FROM v_lineage")
    assert_empty("manifest run linkage mismatch", """
        SELECT m.batch_id FROM batch_manifest m JOIN pipeline_run r USING(run_id)
        WHERE m.sha256<>r.sha256 OR m.batch_name<>r.batch_name OR r.status NOT IN ('ok','warning')
        UNION ALL SELECT r.run_id FROM pipeline_run r LEFT JOIN batch_manifest m USING(run_id)
        WHERE r.status IN ('ok','warning') AND m.batch_id IS NULL
    """)
    assert_empty("accepted delivery is missing a silver version", """
        SELECT b.bronze_id FROM bronze_delivery b LEFT JOIN silver_version v USING(bronze_id)
        WHERE (b.disposition IN ('applied','stale'))<>(v.bronze_id IS NOT NULL)
    """)
    assert_empty("registry source mismatch", """
        SELECT r.event_id FROM event_registry r LEFT JOIN bronze_delivery b USING(bronze_id)
        WHERE b.bronze_id IS NULL OR b.event_id IS NOT r.event_id OR b.disposition='quarantined'
        UNION ALL
        SELECT b.event_id FROM bronze_delivery b LEFT JOIN event_registry r USING(event_id)
        WHERE b.disposition<>'quarantined' AND r.event_id IS NULL
    """)
    assert_empty("version registry link mismatch", """
        SELECT v.event_id FROM silver_version v LEFT JOIN event_registry r USING(event_id)
        WHERE r.event_id IS NULL OR r.bronze_id<>v.bronze_id
    """)
    # Recompute batch content hashes from preserved delivery bytes in exact
    # source order. Never rely on business totals alone to verify source lineage.
    source_mismatch = False
    for m in conn.execute("SELECT batch_id,sha256,bytes FROM batch_manifest"):
        h=hashlib.sha256()
        total=0
        for expected,row in enumerate(conn.execute(
            "SELECT line_number,raw_bytes,raw_json FROM bronze_delivery WHERE batch_id=? ORDER BY line_number",
            (m["batch_id"],)), 1):
            raw=row["raw_bytes"]
            if not isinstance(raw, bytes):
                source_mismatch=True
                continue
            if row["line_number"]!=expected or row["raw_json"]!=raw.decode("utf-8",errors="replace"):
                source_mismatch=True
            h.update(raw)
            total+=len(raw)
        if total!=m["bytes"] or h.hexdigest()!=m["sha256"]:
            source_mismatch=True
    if source_mismatch:
        problems.append("manifest/raw delivery integrity mismatch")

    # Reconcile accepted/duplicate source payloads with registry hashes and
    # Silver materialization. This detects coordinated Silver+Gold changes
    # even when those layers still agree with one another.
    payload_mismatch=False
    for row in conn.execute("""
        SELECT b.raw_bytes,b.event_id,b.disposition,r.payload_hash AS registry_hash,
               v.line_id,v.source_version,v.payload_hash AS silver_hash,
               v.order_id,v.customer_id,v.product_id,v.event_time,v.order_created_at,
               v.channel,v.region,v.status,v.quantity,v.unit_price_cents,v.discount_cents
        FROM bronze_delivery b LEFT JOIN event_registry r USING(event_id)
        LEFT JOIN silver_version v USING(bronze_id)
        WHERE b.disposition<>'quarantined'
    """):
        try:
            event=parse_json(row["raw_bytes"].decode("utf-8"))
            if validate(event) or event["event_id"]!=row["event_id"] or digest(event)!=row["registry_hash"]:
                payload_mismatch=True
                continue
            if row["disposition"] in ("applied","stale"):
                expected_hash=digest({k: v for k,v in event.items() if k!="event_id"})
                fields=("line_id","source_version","order_id","customer_id","product_id",
                        "event_time","order_created_at","channel","region","status","quantity",
                        "unit_price_cents","discount_cents")
                if row["silver_hash"]!=expected_hash or any(row[k]!=event[k] for k in fields):
                    payload_mismatch=True
        except (ValueError,TypeError,AttributeError,KeyError,RecursionError):
            payload_mismatch=True
    if payload_mismatch:
        problems.append("source payload/registry/silver mismatch")
    return problems
