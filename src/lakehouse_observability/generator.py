"""Deterministic synthetic full-state CDC deliveries; no real customer or order data."""
from datetime import datetime, timezone, timedelta
from pathlib import Path
from random import Random
from .contracts import CHANNELS, REGIONS, PRODUCTS, canonical_json


def _stamp(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def generate(directory, lines=6000, seed=42):
    if lines < 20:
        raise ValueError("generate at least 20 order lines")
    rng = Random(seed)
    directory = Path(directory)
    if directory.exists() and any(directory.iterdir()):
        raise ValueError("generator requires a new empty directory; no source files are overwritten")
    directory.mkdir(parents=True, exist_ok=True)
    waves = [[], [], [], []]
    earliest = datetime(2026, 1, 1, tzinfo=timezone.utc)
    products = tuple(PRODUCTS)
    order_no = 0
    order_remaining = 0
    for i in range(1, lines + 1):
        if order_remaining == 0:
            order_no += 1
            order_remaining = rng.choices([1,2,3,4], [60,26,10,4])[0]
            created = earliest + timedelta(days=rng.randrange(30), seconds=rng.randrange(86400))
            region = rng.choices(REGIONS, [50,18,17,9,6])[0]
            channel = rng.choices(CHANNELS, [44,36,20])[0]
            customer = f"CUS-{rng.randrange(1,max(10,lines//3)):06d}"
        order_remaining -= 1
        qty = rng.choices([1,2,3,4], [65,25,8,2])[0]
        price = rng.randrange(1900, 260_000)
        discount = price*qty*rng.choice([0,0,0,5,10,15,20])//100
        def make(v, status, hours, **overrides):
            event = {"schema_version": 1, "event_id": f"EVT-{i:06d}-{v}", "line_id": f"LIN-{i:06d}",
                     "order_id": f"ORD-{order_no:06d}", "customer_id": customer,
                     "product_id": products[i%len(products)], "event_time": _stamp(created+timedelta(hours=hours)),
                     "order_created_at": _stamp(created), "source_version": v, "channel": channel,
                     "region": region, "status": status, "quantity": qty,
                     "unit_price_cents": price, "discount_cents": discount}
            event.update(overrides)
            return event
        initial = make(1, "placed", 0)
        waves[0].append(initial)
        lifecycle = rng.random()
        if lifecycle < .07:
            waves[1].append(make(2, "cancelled", 3))
        elif lifecycle < .13:
            pass
        else:
            paid = make(2, "paid", 2)
            if i % 17 == 0:
                # Out-of-order CDC: the newer full-state snapshot is visible first.
                waves[1].append(make(3, "shipped", 24))
                waves[2].append(paid)
            else:
                waves[1].append(paid)
            if lifecycle > .25:
                waves[2].append(make(4, "delivered", 72+rng.randrange(72)))
            elif lifecycle > .18:
                if i % 17 != 0:
                    waves[2].append(make(3, "shipped", 24))
            if i % 23 == 0:
                # Retroactive region attribution + financial correction, full state.
                latest_status = "delivered" if lifecycle > .25 else "shipped" if lifecycle > .18 or i % 17 == 0 else "paid"
                waves[3].append(make(5, latest_status, 160, region=REGIONS[(REGIONS.index(region)+1)%len(REGIONS)],
                                     discount_cents=min(qty*price, discount+200)))
        if i % 11 == 0:
            waves[2].append(dict(initial))  # exactly repeated event identity
        if i % 41 == 0:
            waves[3].append(dict(initial, event_id=f"EVT-ALIAS-{i:06d}"))  # same business version
        if i % 79 == 0:
            waves[3].append(dict(initial, quantity=qty+1))  # same id, different payload
        if i % 97 == 0:
            waves[3].append(dict(initial, event_id=f"EVT-CONFLICT-{i:06d}", quantity=qty+1))
        if i % 101 == 0:
            waves[3].append(dict(initial, event_id=f"EVT-INVALID-{i:06d}", quantity=-4))
    # Two explicit raw malformed records distinguish parsing from contract errors.
    waves[3] += ['{"bad":', '{"event_id":"EVT-MISSING","schema_version":1}']
    summaries = []
    for ix, records in enumerate(waves, 1):
        rng.shuffle(records)
        target = directory / f"{ix:02d}_{('initial','updates','late_and_retry','corrections_and_faults')[ix-1]}.jsonl"
        with target.open("x", encoding="utf-8", newline="\n") as f:
            for event in records:
                f.write((event if isinstance(event,str) else canonical_json(event))+"\n")
        summaries.append((target.name, len(records)))
    return summaries
