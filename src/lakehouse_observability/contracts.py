"""Versioned contract for full-state order-line CDC events."""
from datetime import datetime, timezone
import hashlib
import json
import re

SCHEMA_VERSION = 1
STATUSES = ("placed", "paid", "shipped", "delivered", "cancelled")
CHANNELS = ("app", "web", "marketplace")
REGIONS = ("SE", "S", "NE", "CO", "N")
CATEGORIES = ("electronics", "home", "sports", "fashion", "books")
# Fixed synthetic catalog; prices are snapshots on order lines, not master data.
PRODUCTS = {f"SKU-{i:03d}": CATEGORIES[(i - 1) % len(CATEGORIES)] for i in range(1, 51)}
REQUIRED = (
    "schema_version", "event_id", "line_id", "order_id", "customer_id", "product_id",
    "event_time", "order_created_at", "source_version", "channel", "region",
    "status", "quantity", "unit_price_cents", "discount_cents",
)
IDENTIFIERS = {"event_id": r"EVT-[A-Za-z0-9_-]{1,60}", "line_id": r"LIN-[A-Za-z0-9_-]{1,60}",
               "order_id": r"ORD-[A-Za-z0-9_-]{1,60}", "customer_id": r"CUS-[A-Za-z0-9_-]{1,60}"}


def canonical_json(obj):
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def digest(obj):
    return hashlib.sha256(canonical_json(obj).encode("utf-8")).hexdigest()


def parse_utc(value):
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", value):
        raise ValueError("timestamp must be RFC3339 UTC with whole seconds and trailing Z")
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def validate(event):
    """Return stable machine-readable errors. All field errors are retained."""
    if not isinstance(event, dict):
        return ["payload_not_object"]
    errors = []
    missing = sorted(set(REQUIRED) - set(event))
    unknown = sorted(set(event) - set(REQUIRED))
    errors.extend(f"missing:{k}" for k in missing)
    errors.extend(f"unknown:{k}" for k in unknown)
    if missing:
        return errors
    if type(event["schema_version"]) is not int or event["schema_version"] != SCHEMA_VERSION:
        errors.append("unsupported_schema_version")
    for key, pattern in IDENTIFIERS.items():
        if not isinstance(event[key], str) or not re.fullmatch(pattern, event[key]):
            errors.append(f"invalid:{key}")
    enums = {"product_id": PRODUCTS, "status": STATUSES, "channel": CHANNELS, "region": REGIONS}
    for key, choices in enums.items():
        if not isinstance(event[key], str) or event[key] not in choices:
            errors.append(f"invalid:{key}")
    for key, low, high in (("source_version", 1, 2_147_483_647), ("quantity", 1, 1000),
                           ("unit_price_cents", 1, 10_000_000), ("discount_cents", 0, 10_000_000_000)):
        if type(event[key]) is not int or not low <= event[key] <= high:
            errors.append(f"out_of_range:{key}")
    if all(type(event[k]) is int for k in ("quantity", "unit_price_cents", "discount_cents")):
        if event["discount_cents"] > event["quantity"] * event["unit_price_cents"]:
            errors.append("discount_exceeds_line_gross")
    times = {}
    for key in ("event_time", "order_created_at"):
        try:
            times[key] = parse_utc(event[key])
        except (ValueError, TypeError, OverflowError):
            errors.append(f"invalid:{key}")
    if len(times) == 2 and times["event_time"] < times["order_created_at"]:
        errors.append("event_before_order")
    return errors


def parse_json(line):
    """Reject duplicate keys and non-standard constants, which defeat canonical hashing."""
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate_json_key")
            result[key] = value
        return result
    def bad_constant(value):
        raise ValueError("nonfinite_json_constant")
    value = json.loads(line, object_pairs_hook=pairs, parse_constant=bad_constant)
    # A JSON parser can accept escaped lone surrogates or exponent overflow
    # (1e999 -> infinity). Neither can be represented as our strict canonical
    # UTF-8 JSON. Reject before SQLite/ODBC or hashing can abort a micro-batch.
    canonical_json(value).encode("utf-8")
    return value
