#!/usr/bin/env python3
"""Synthetic inventory-event generator for experiment 001. Python standard library only.

Writes one gzipped NDJSON file per month:  <out>/<label>/YYYY-MM.ndjson.gz  plus manifest.json.

Deterministic: the same --seed, --events, --years, --end and --growth give byte-identical
files no matter how many --workers run, because every month is its own shard with its own seed.

  python generate.py --size S --out /data              # 10 M events, 3 years
  python generate.py --events 2000000 --years 10       # custom
  python generate.py --preview 5                       # print 5 events, write nothing
"""
import argparse
import bisect
import gzip
import hashlib
import io
import json
import os
import random
import sys
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from multiprocessing import Pool

GENERATOR_VERSION = 1
SIZES = {"S": 10_000_000, "M": 50_000_000, "L": 150_000_000}

# --- The fictional business -------------------------------------------------------------

N_STORES = 2_000           # tenants; a few big ones produce most of the events (power law)
N_ALWAYS_OPEN = 50         # the biggest stores exist from day one, the rest join over time
TOTAL_ITEMS = 2_000_000    # catalogue items across all stores
SKUS_PER_ITEM = 6          # each item has up to 6 variants (sizes/colours); sku_id = item_id * 10 + k

# reason: (share of events, {channel: weight}, ref_type, has_actor_probability)
REASONS = {
    "sale":         (0.42, {"web": 35, "pos": 40, "marketplace": 25}, "order", None),
    "return":       (0.03, {"web": 50, "pos": 50}, "order", None),
    "restock":      (0.12, {"pos": 40, "import": 35, "api": 25}, "purchase_order", 0.7),
    "adjustment":   (0.08, {"pos": 60, "web": 40}, None, 1.0),
    "price_change": (0.15, {"web": 45, "import": 35, "api": 20}, "batch", 0.6),
    "reserve":      (0.08, {"web": 60, "marketplace": 40}, "order", 0.0),
    "release":      (0.06, {"web": 60, "marketplace": 30, "system": 10}, "order", 0.0),
    "transfer":     (0.03, {"pos": 70, "web": 30}, "transfer", 1.0),
    "count":        (0.03, {"pos": 100}, "count_session", 1.0),
}
# How many of each reference exist by the end of the history (ids grow with time)
REF_POOL = {"order": 60_000_000, "purchase_order": 900_000, "batch": 250_000,
            "transfer": 120_000, "count_session": 40_000}

SIZES_ATTR = ["XS", "S", "M", "L", "XL", "XXL"]
COLORS = ["black", "white", "navy", "grey", "red", "green", "blue", "beige", "olive", "pink"]
MATERIALS = ["cotton", "wool", "linen", "leather", "steel", "oak", "glass", "ceramic"]

# Hour-of-day activity (UTC), shops busiest from late morning to evening
HOURLY = [2, 1.5, 1, 1, 1, 1.5, 2.5, 4, 6, 7, 7.5, 7.5, 7, 7, 7, 7, 7.5, 8, 8.5, 8.5, 8, 6.5, 4.5, 3]
HOUR_CUM = [sum(HOURLY[: i + 1]) for i in range(24)]
WEEKDAY = [1.0, 1.0, 1.0, 1.05, 1.1, 1.25, 0.9]          # Mon..Sun
MONTH = {1: 0.85, 2: 0.9, 11: 1.2, 12: 1.45}              # January dip, holiday season


# --- Static tables shared by all workers (deterministic from the seed) --------------------

def build_world(seed):
    rng = random.Random(f"{seed}:world")
    weights = [1 / (i + 1) ** 0.95 for i in range(N_STORES)]   # biggest store ~10% of events
    total = sum(weights)
    store_cum, acc = [], 0.0
    for w in weights:
        acc += w / total
        store_cum.append(acc)
    # Each store gets a slice of the item id space proportional to its size (at least 300 items)
    item_start, item_count, nxt = [], [], 1
    for w in weights:
        n = max(300, int(TOTAL_ITEMS * w / total))
        item_start.append(nxt)
        item_count.append(n)
        nxt += n
    staff = [max(2, min(60, int(400 * w / weights[0]))) for w in weights]
    opens_at = [0.0 if i < N_ALWAYS_OPEN else rng.random() * 0.9 for i in range(N_STORES)]
    reasons = list(REASONS)
    reason_cum, acc = [], 0.0
    for r in reasons:
        acc += REASONS[r][0]
        reason_cum.append(acc)
    return {"store_cum": store_cum, "item_start": item_start, "item_count": item_count,
            "staff": staff, "opens_at": opens_at, "reasons": reasons, "reason_cum": reason_cum}


def day_weights(days, seed, growth):
    rng = random.Random(f"{seed}:days")
    out = []
    for i, d in enumerate(days):
        w = growth ** (i / 365.0) * WEEKDAY[d.weekday()] * MONTH.get(d.month, 1.0)
        if d.month == 11 and d.weekday() == 4 and 23 <= d.day <= 29:   # Black Friday
            w *= 3.0
        if d.month == 11 and d.weekday() == 0 and 26 <= d.day <= 30:   # Cyber Monday
            w *= 2.0
        out.append(w * rng.uniform(0.9, 1.1))
    return out


def allocate(total, weights):
    """Split `total` into integer counts proportional to weights (largest remainder)."""
    s = sum(weights)
    raw = [total * w / s for w in weights]
    counts = [int(x) for x in raw]
    rest = sorted(range(len(raw)), key=lambda i: raw[i] - counts[i], reverse=True)
    for i in rest[: total - sum(counts)]:
        counts[i] += 1
    return counts


# --- Event generation ---------------------------------------------------------------------

WORLD = None


def _init_worker(world):
    global WORLD
    WORLD = world


def sku_attributes(sku_id):
    h = (sku_id * 2654435761) & 0xFFFFFFFF
    kind = h % 10
    if kind < 6:
        return {"size": SIZES_ATTR[(h >> 4) % 6], "color": COLORS[(h >> 8) % 10]}
    if kind < 8:
        return {"material": MATERIALS[(h >> 4) % 8], "color": COLORS[(h >> 8) % 10]}
    return None


def base_price(sku_id):
    h = (sku_id * 2246822519) & 0xFFFFFFFF
    return 199 + h % 19_800          # $1.99 .. $199.99


def ref_id(rng, ref_type, progress):
    pool = max(1, int(REF_POOL[ref_type] * progress))
    lag = int(rng.expovariate(1 / 50)) if ref_type == "order" else int(rng.expovariate(1 / 5))
    return max(1, pool - lag)


def make_event(rng, ts_ms, progress):
    w = WORLD
    # Store: power-law by size, but only stores that have opened by now
    while True:
        s = bisect.bisect_left(w["store_cum"], rng.random())
        s = min(s, N_STORES - 1)
        if w["opens_at"][s] <= progress:
            break
    store_id = s + 1
    item_id = w["item_start"][s] + int(w["item_count"][s] * rng.random() ** 2.5)   # hot items
    reason = w["reasons"][bisect.bisect_left(w["reason_cum"], rng.random() * w["reason_cum"][-1])]
    _, channels, rtype, actor_p = REASONS[reason]
    channel = rng.choices(list(channels), weights=list(channels.values()))[0]

    item_level = reason == "price_change" and rng.random() < 0.3
    sku_id = None if item_level else item_id * 10 + int(SKUS_PER_ITEM * rng.random() ** 1.5)

    if actor_p is None:                              # sales/returns: staff only at the till
        has_actor = channel == "pos"
    else:
        has_actor = rng.random() < actor_p
    actor_id = store_id * 100 + rng.randrange(w["staff"][s]) if has_actor else None

    if rtype and not (reason == "price_change" and rng.random() < 0.5):
        ref_type, rid = rtype, ref_id(rng, rtype, progress)
    else:
        ref_type, rid = None, None

    if reason == "sale":
        delta = -1 if rng.random() < 0.8 else -rng.randint(2, 4)
    elif reason in ("return", "release"):
        delta = 1
    elif reason == "reserve":
        delta = -1
    elif reason == "restock":
        delta = rng.choice((6, 12, 12, 24, 24, 48)) if rng.random() < 0.7 else rng.randint(1, 60)
    elif reason == "price_change":
        delta = 0
    else:                                            # adjustment, transfer, count
        delta = rng.choice((-1, 1)) * rng.randint(1, 5)
    stock_after = max(0, int(rng.random() ** 2 * 60) + (delta if delta < 0 else 0))

    price = base_price(sku_id or item_id * 10)
    price_delta = 0
    if reason == "price_change":
        price_delta = int(price * rng.uniform(-0.2, 0.2)) or 1
        price += price_delta
    cost = price * 55 // 100
    cost_delta = int(cost * rng.uniform(-0.05, 0.08)) if reason == "restock" and rng.random() < 0.15 else 0

    sec, ms = divmod(ts_ms, 1000)
    return {
        "created_at": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(sec)) + f".{ms:03d}Z",
        "store_id": store_id,
        "item_id": item_id,
        "sku_id": sku_id,
        "actor_id": actor_id,
        "channel": channel,
        "reason": reason,
        "ref_type": ref_type,
        "ref_id": rid,
        "stock_delta": delta,
        "stock_after": stock_after,
        "price_cents": price,
        "price_delta_cents": price_delta,
        "cost_cents": cost,
        "cost_delta_cents": cost_delta,
        "attributes": sku_attributes(sku_id) if sku_id else None,
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
    }


def day_events(rng, day, count, first_index, total):
    """Events of one day, in time order."""
    day_ms = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()) * 1000
    stamps = []
    for _ in range(count):
        hour = bisect.bisect_left(HOUR_CUM, rng.random() * HOUR_CUM[-1])
        stamps.append(day_ms + hour * 3_600_000 + rng.randrange(3_600_000))
    stamps.sort()
    for i, ts in enumerate(stamps):
        yield make_event(rng, ts, (first_index + i) / total)


def write_month(job):
    month, days, first_index, total, seed, out_dir = job
    path = os.path.join(out_dir, f"{month}.ndjson.gz")
    count = sum(c for _, c in days)
    if os.path.exists(path):                          # resume: finished months are skipped
        return month, count, os.path.getsize(path), True
    rng = random.Random(int.from_bytes(hashlib.sha256(f"{seed}:{month}".encode()).digest()[:8], "big"))
    tmp = path + ".tmp"
    dumps = json.JSONEncoder(separators=(",", ":")).encode
    idx = first_index
    # mtime=0 and no file name in the gzip header, so files are byte-identical between runs
    with open(tmp, "wb") as raw, \
         gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=3, mtime=0) as gz, \
         io.TextIOWrapper(gz, encoding="utf-8", newline="\n") as f:
        buf = []
        for day, c in days:
            for ev in day_events(rng, day, c, idx, total):
                buf.append(dumps(ev))
                if len(buf) >= 20_000:
                    f.write("\n".join(buf) + "\n")
                    buf.clear()
            idx += c
        if buf:
            f.write("\n".join(buf) + "\n")
    os.replace(tmp, path)
    return month, count, os.path.getsize(path), False


# --- CLI ----------------------------------------------------------------------------------

def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--size", choices=SIZES, help="S=10M, M=50M, L=150M events")
    p.add_argument("--events", type=int, help="custom number of events (instead of --size)")
    p.add_argument("--years", type=float, default=3, help="history length (default 3)")
    p.add_argument("--end", default="2026-12-01", help="history ends just before this date (fixed for reproducibility)")
    p.add_argument("--growth", type=float, default=1.6, help="yearly growth of event volume (default 1.6)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    p.add_argument("--out", default="data", help="output folder")
    p.add_argument("--preview", type=int, metavar="N", help="print N sample events and exit")
    a = p.parse_args()

    world = build_world(a.seed)
    if a.preview:
        _init_worker(world)
        rng = random.Random(a.seed)
        last_day = date.fromisoformat(a.end) - timedelta(days=1)
        for ev in day_events(rng, last_day, a.preview, 10**9, 10**9 + a.preview):   # as at the end of history
            print(json.dumps(ev))
        return

    total = a.events or SIZES.get(a.size or "", 0)
    if not total:
        p.error("give --size or --events")
    label = a.size if a.size and not a.events else f"{total}"
    out_dir = os.path.join(a.out, f"{label}-{a.years:g}y-seed{a.seed}")
    os.makedirs(out_dir, exist_ok=True)

    end = date.fromisoformat(a.end)
    start = end - timedelta(days=round(a.years * 365.25))
    days = [start + timedelta(days=i) for i in range((end - start).days)]
    counts = allocate(total, day_weights(days, a.seed, a.growth))

    jobs, month_days, idx, month_first = [], [], 0, 0
    for d, c in zip(days, counts):
        key = f"{d.year:04d}-{d.month:02d}"
        if month_days and key != month_key:
            jobs.append((month_key, month_days, month_first, total, a.seed, out_dir))
            month_days, month_first = [], idx
        month_key = key
        month_days.append((d, c))
        idx += c
    jobs.append((month_key, month_days, month_first, total, a.seed, out_dir))

    print(f"{total:,} events, {start} .. {end - timedelta(days=1)}, {len(jobs)} monthly files, "
          f"{a.workers} workers -> {out_dir}", flush=True)
    t0, done, months = time.time(), 0, {}
    with Pool(a.workers, initializer=_init_worker, initargs=(world,)) as pool:
        for month, count, size, skipped in pool.imap_unordered(write_month, jobs):
            done += count
            months[month] = {"events": count, "bytes_gz": size}
            rate = done / max(time.time() - t0, 1e-9)
            print(f"  {month}  {count:>11,} events  {size / 1e6:8.1f} MB{'  (existing)' if skipped else ''}"
                  f"   total {done / total:6.1%}  {rate:,.0f} ev/s", flush=True)

    manifest = {
        "generator_version": GENERATOR_VERSION, "events": total, "years": a.years, "start": str(start),
        "end_exclusive": str(end), "growth": a.growth, "seed": a.seed, "stores": N_STORES,
        "seconds": round(time.time() - t0, 1),
        "bytes_gz": sum(m["bytes_gz"] for m in months.values()),
        "months": dict(sorted(months.items())),
    }
    with open(os.path.join(out_dir, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=2)
    print(f"done in {manifest['seconds']}s, {manifest['bytes_gz'] / 1e9:.2f} GB gzipped", flush=True)


if __name__ == "__main__":
    sys.exit(main())
