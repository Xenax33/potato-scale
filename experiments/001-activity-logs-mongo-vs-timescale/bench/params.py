#!/usr/bin/env python3
"""Pick the benchmark's query parameters from a dataset, once. Every variant gets the same ones.

  params.py DATASET_DIR OUT_JSON [--seed 42] [--per-query 30] [--q8-day 2026-11-27] [--workers N]

Parameters come from events sampled uniformly from the dataset, so busy stores and hot items come up as often
as they would in real traffic. Q1 page 200 needs items with at least 5,000 events, so it uses the busiest
(store, item) pairs instead, and the keyset variant of it starts after the exact row page 200 would start at.
Deterministic: the same dataset and seed give the same file. Standard library only.
"""
import argparse
import glob
import gzip
import hashlib
import json
import os
import random
from collections import Counter
from datetime import datetime, timedelta, timezone
from multiprocessing import Pool

PAGE = 25
DEEP_PAGE = 200
DEEP_OFFSET = (DEEP_PAGE - 1) * PAGE        # rows skipped to reach page 200
CANDIDATES = 5000                            # events sampled from the whole dataset
TEMPLATES = 2000                             # sampled events the write tests (W1, W2) copy


def day(s):
    return datetime.fromisoformat(s).astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def scan_month(job):
    """Sample candidate events and count events per (store, item) in one month file."""
    path, seed, keep_below = job
    cands, pairs = [], Counter()
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            e = json.loads(line)
            pairs[(e["store_id"], e["item_id"])] += 1
            h = hashlib.blake2b(f"{seed}:{e['event_id']}".encode(), digest_size=8).digest()
            if int.from_bytes(h, "big") < keep_below:
                cands.append(e)
    # An item needs ~140 events a month on average to reach page 200 over 3 years; quieter months don't matter
    return cands, {k: n for k, n in pairs.items() if n >= 20}


def collect_times(job):
    """All created_at values of the chosen (store, item) pairs in one month file."""
    path, keys = job
    keys = {tuple(k) for k in keys}
    out = {}
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            e = json.loads(line)
            k = (e["store_id"], e["item_id"])
            if k in keys:
                out.setdefault(k, []).append(e["created_at"])
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("dataset_dir")
    p.add_argument("out")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--per-query", type=int, default=30)
    p.add_argument("--q8-day", default="2026-11-27", help="Q8's day (default: Black Friday 2026)")
    p.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    a = p.parse_args()

    manifest = json.load(open(os.path.join(a.dataset_dir, "manifest.json")))
    end = datetime.fromisoformat(manifest["end_exclusive"]).replace(tzinfo=timezone.utc)
    files = sorted(glob.glob(os.path.join(a.dataset_dir, "*.ndjson.gz")))
    keep_below = int(2**64 * min(1.0, CANDIDATES / manifest["events"]))

    cands, pairs = [], Counter()
    with Pool(a.workers) as pool:
        for c, pr in pool.imap_unordered(scan_month, [(f, a.seed, keep_below) for f in files]):
            cands += c
            pairs.update(pr)
        busiest = [k for k, _ in sorted(pairs.items(), key=lambda kv: (-kv[1], kv[0]))[:3 * a.per_query]]
        times = {}
        for part in pool.imap_unordered(collect_times, [(f, busiest) for f in files]):
            for k, v in part.items():
                times.setdefault(k, []).extend(v)
    cands.sort(key=lambda e: e["event_id"])        # pool order varies; the sample must not
    rng = random.Random(a.seed)
    n = a.per_query
    used = set()

    def pick(pred=lambda e: True):
        chosen = rng.sample([e for e in cands if pred(e)], n)
        used.update(e["event_id"] for e in chosen)
        return chosen

    # Q1 page 200 / keyset: the busiest pairs with at least page 200's worth of events (else the busiest there are)
    deep = []
    for k in busiest:
        ts = sorted(times[k], reverse=True)
        if len(ts) > DEEP_OFFSET:
            deep.append({"store_id": k[0], "item_id": k[1], "events": len(ts), "offset": DEEP_OFFSET,
                         # keyset: "the next 25 after the last row of page 199"
                         "before": ts[DEEP_OFFSET - 1]})
    deep = deep[:n]

    params = {
        "dataset": os.path.basename(os.path.normpath(a.dataset_dir)),
        "events": manifest["events"],
        "seed": a.seed,
        "end": iso(end),
        "page_size": PAGE,
        "Q1": [{"store_id": e["store_id"], "item_id": e["item_id"]} for e in pick()],
        "Q1_page200": [{k: d[k] for k in ("store_id", "item_id", "offset", "events")} for d in deep],
        "Q1_keyset": [{k: d[k] for k in ("store_id", "item_id", "before", "events")} for d in deep],
        "Q2": [{"store_id": e["store_id"], "sku_id": e["sku_id"]} for e in pick(lambda e: e["sku_id"] is not None)],
        "Q3": [{"store_id": e["store_id"], "actor_id": e["actor_id"],
                "from": iso(day(e["created_at"]) + timedelta(days=1) - timedelta(days=30)),
                "to": iso(day(e["created_at"]) + timedelta(days=1))}
               for e in pick(lambda e: e["actor_id"] is not None)],
        "Q4": [{"store_id": e["store_id"], "ref_type": e["ref_type"], "ref_id": e["ref_id"]}
               for e in pick(lambda e: e["ref_type"] is not None)],
        "Q5": [{"store_id": e["store_id"],
                "from": iso(day(e["created_at"]) + timedelta(days=1) - timedelta(days=7)),
                "to": iso(day(e["created_at"]) + timedelta(days=1))} for e in pick()],
        "Q6": [{"reason": "reserve", "from": iso(end - timedelta(days=3)), "to": iso(end)}],
        "Q7": [{"store_id": e["store_id"], "from": iso(end - timedelta(days=365)), "to": iso(end)} for e in pick()],
        "Q8": [{"from": iso(day(a.q8_day + "T00:00:00+00:00")),
                "to": iso(day(a.q8_day + "T00:00:00+00:00") + timedelta(days=1))}],
        "R1": {"older_than": iso(end.replace(year=end.year - 2))},
    }
    # Templates for the write tests come from events no query uses, so new rows don't pile onto the queried keys
    spare = [e for e in cands if e["event_id"] not in used]
    params["templates"] = rng.sample(spare, min(TEMPLATES, len(spare)))
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out + ".tmp", "w") as f:
        json.dump(params, f, indent=1)
    os.replace(a.out + ".tmp", a.out)
    print(f"  {len(cands):,} candidate events; Q1 page 200: {len(deep)} items with > {DEEP_OFFSET:,} events "
          f"(busiest {max((d['events'] for d in deep), default=0):,})")


if __name__ == "__main__":
    main()
