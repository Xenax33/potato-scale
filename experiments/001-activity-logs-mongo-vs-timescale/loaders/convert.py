#!/usr/bin/env python3
"""Convert a generated dataset into an engine's bulk-load format, once, before any timed load.

  convert.py FORMAT IN_DIR OUT_DIR [--workers N]

  pg        CSV for Postgres COPY                     (P1, T1, T2)
  bson      BSON documents for mongorestore           (M1, M2)
  bson-ts   same, with store_id under `meta`          (M3 time-series)

Reads IN_DIR/YYYY-MM.ndjson.gz and writes OUT_DIR/YYYY-MM.<csv|bson>.gz. Files that already exist are
skipped, so a dataset is converted once and reused by every variant. This step is untimed on purpose:
the timed load should measure the database, not this script. Standard library only.

Why BSON and not JSON for MongoDB: COPY hands CSV straight to Postgres, which parses it itself, so the
load client does almost nothing. mongoimport instead parses every JSON document on the client, and on
the lab that took ~3 CPU cores while mongod sat at ~0.5: the load measured mongoimport, not MongoDB.
BSON is MongoDB's own format, so mongorestore passes the documents through, like psql does for COPY.
"""
import argparse
import csv
import glob
import gzip
import io
import json
import os
import struct
import sys
import uuid
from datetime import datetime, timedelta, timezone
from multiprocessing import Pool

PG_COLUMNS = ["created_at", "store_id", "item_id", "sku_id", "actor_id", "channel", "reason",
              "ref_type", "ref_id", "stock_delta", "stock_after", "price_cents", "price_delta_cents",
              "cost_cents", "cost_delta_cents", "attributes", "event_id"]

dumps = json.JSONEncoder(separators=(",", ":")).encode


def to_pg(e):
    if e["attributes"] is not None:
        e["attributes"] = dumps(e["attributes"])
    return [e[c] for c in PG_COLUMNS]          # None -> empty unquoted field -> NULL


EPOCH, _MS = datetime(1970, 1, 1, tzinfo=timezone.utc), timedelta(milliseconds=1)
pack_i32, pack_i64, pack_f64 = struct.Struct("<i").pack, struct.Struct("<q").pack, struct.Struct("<d").pack


def bson_doc(d):
    """Encode a dict as one BSON document. Numbers are typed the way mongoimport types JSON numbers:
    int32 when they fit, else int64; floats as double."""
    body = b"".join(bson_element(k, v) for k, v in d.items())
    return pack_i32(len(body) + 5) + body + b"\x00"


def bson_element(key, v):
    name = key.encode() + b"\x00"
    if isinstance(v, bool):
        return b"\x08" + name + (b"\x01" if v else b"\x00")
    if isinstance(v, int):
        return (b"\x10" + name + pack_i32(v)) if -2**31 <= v < 2**31 else (b"\x12" + name + pack_i64(v))
    if isinstance(v, float):
        return b"\x01" + name + pack_f64(v)
    if isinstance(v, str):
        s = v.encode()
        return b"\x02" + name + pack_i32(len(s) + 1) + s + b"\x00"
    if isinstance(v, dict):
        return b"\x03" + name + bson_doc(v)
    if isinstance(v, list):
        return b"\x04" + name + bson_doc({str(i): x for i, x in enumerate(v)})
    if isinstance(v, datetime):                     # UTC datetime, milliseconds since 1970
        return b"\x09" + name + pack_i64((v - EPOCH) // _MS)
    if isinstance(v, uuid.UUID):                    # binary, subtype 4 (UUID)
        return b"\x05" + name + pack_i32(16) + b"\x04" + v.bytes
    if v is None:
        return b"\x0a" + name
    raise TypeError(f"can't encode {key}={v!r} as BSON")


def to_mongo(e, timeseries):
    """Nested document; empty fields are left out rather than stored as null."""
    d = {"created_at": datetime.fromisoformat(e["created_at"])}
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
    d["event_id"] = uuid.UUID(e["event_id"])
    return bson_doc(d)


def convert_file(job):
    fmt, src, out_dir = job
    month = os.path.basename(src).split(".")[0]
    dst = os.path.join(out_dir, f"{month}.{'csv' if fmt == 'pg' else 'bson'}.gz")
    if os.path.exists(dst):
        return month, None
    tmp = dst + ".tmp"
    n = 0
    loads = json.loads
    with gzip.open(src, "rt", encoding="utf-8") as fin, open(tmp, "wb") as raw, \
         gzip.GzipFile(filename="", mode="wb", fileobj=raw, compresslevel=1, mtime=0) as gz:
        if fmt == "pg":
            with io.TextIOWrapper(gz, encoding="utf-8", newline="\n") as fout:
                w = csv.writer(fout, lineterminator="\n")
                for line in fin:
                    w.writerow(to_pg(loads(line)))
                    n += 1
        else:                                       # BSON documents back to back, as in a .bson dump file
            ts = fmt == "bson-ts"
            for line in fin:
                gz.write(to_mongo(loads(line), ts))
                n += 1
    os.replace(tmp, dst)
    return month, n


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("format", choices=["pg", "bson", "bson-ts"])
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
