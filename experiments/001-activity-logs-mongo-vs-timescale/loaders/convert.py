#!/usr/bin/env python3
"""Convert a generated dataset into an engine's bulk-load format, once, before any timed load.

  convert.py FORMAT IN_DIR OUT_DIR [--workers N]

  pg        CSV for Postgres COPY                     (P1, T1, T2)
  mongo     Extended JSON documents for mongoimport   (M1, M2)
  mongo-ts  same, with store_id under `meta`          (M3 time-series)

Reads IN_DIR/YYYY-MM.ndjson.gz and writes OUT_DIR/YYYY-MM.<csv|json>.gz. Files that already exist are
skipped, so a dataset is converted once and reused by every variant. This step is untimed on purpose:
the timed load should measure the database, not this script. Standard library only.
"""
import argparse
import base64
import csv
import glob
import gzip
import io
import json
import os
import sys
import uuid
from multiprocessing import Pool

PG_COLUMNS = ["created_at", "store_id", "item_id", "sku_id", "actor_id", "channel", "reason",
              "ref_type", "ref_id", "stock_delta", "stock_after", "price_cents", "price_delta_cents",
              "cost_cents", "cost_delta_cents", "attributes", "event_id"]

dumps = json.JSONEncoder(separators=(",", ":")).encode


def to_pg(e):
    if e["attributes"] is not None:
        e["attributes"] = dumps(e["attributes"])
    return [e[c] for c in PG_COLUMNS]          # None -> empty unquoted field -> NULL


def to_mongo(e, timeseries):
    """Nested document; empty fields are left out rather than stored as null."""
    d = {"created_at": {"$date": e["created_at"]}}
    if timeseries:
        d["meta"] = {"store_id": e["store_id"]}
    else:
        d["store_id"] = e["store_id"]
    d["item_id"] = e["item_id"]
    if e["sku_id"] is not None:
        d["sku_id"] = e["sku_id"]
    if e["actor_id"] is not None:
        d["actor_id"] = e["actor_id"]
    d["channel"] = e["channel"]
    d["reason"] = e["reason"]
    if e["ref_type"] is not None:
        d["ref"] = {"type": e["ref_type"], "id": e["ref_id"]}
    d["stock"] = {"delta": e["stock_delta"], "after": e["stock_after"]}
    d["price"] = {"cents": e["price_cents"], "delta_cents": e["price_delta_cents"],
                  "cost_cents": e["cost_cents"], "cost_delta_cents": e["cost_delta_cents"]}
    if e["attributes"] is not None:
        d["attributes"] = e["attributes"]
    d["event_id"] = {"$binary": {"base64": base64.b64encode(uuid.UUID(e["event_id"]).bytes).decode(),
                                 "subType": "04"}}
    return dumps(d)


def convert_file(job):
    fmt, src, out_dir = job
    month = os.path.basename(src).split(".")[0]
    dst = os.path.join(out_dir, f"{month}.{'csv' if fmt == 'pg' else 'json'}.gz")
    if os.path.exists(dst):
        return month, None
    tmp = dst + ".tmp"
    n = 0
    with gzip.open(src, "rt", encoding="utf-8") as fin, open(tmp, "wb") as raw, \
         gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=1, mtime=0) as gz, \
         io.TextIOWrapper(gz, encoding="utf-8", newline="\n") as fout:
        loads = json.loads
        if fmt == "pg":
            w = csv.writer(fout, lineterminator="\n")
            for line in fin:
                w.writerow(to_pg(loads(line)))
                n += 1
        else:
            ts = fmt == "mongo-ts"
            for line in fin:
                fout.write(to_mongo(loads(line), ts))
                fout.write("\n")
                n += 1
    os.replace(tmp, dst)
    return month, n


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("format", choices=["pg", "mongo", "mongo-ts"])
    p.add_argument("in_dir")
    p.add_argument("out_dir")
    p.add_argument("--workers", type=int, default=os.cpu_count() or 1)
    a = p.parse_args()

    files = sorted(glob.glob(os.path.join(a.in_dir, "*.ndjson.gz")))
    if not files:
        sys.exit(f"no *.ndjson.gz files in {a.in_dir}")
    os.makedirs(a.out_dir, exist_ok=True)
    with Pool(a.workers) as pool:
        for month, n in pool.imap_unordered(convert_file, [(a.format, f, a.out_dir) for f in files]):
            if n is not None:
                print(f"    converted {month}: {n:,} rows", flush=True)


if __name__ == "__main__":
    main()
