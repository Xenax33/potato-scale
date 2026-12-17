#!/usr/bin/env python3
"""Benchmark client for experiment 001. Run by bench.sh inside the potato-001-bench container.

  run.py check     VARIANT PARAMS                   is VARIANT loaded, untouched, with the dataset's row count?
  run.py reads     VARIANT PARAMS --mode warm ...   Q1..Q8, every query warmed up then timed
  run.py read-once VARIANT PARAMS --query Q --index I --mode cold   one timed query (bench.sh restarts the DB first)
  run.py w1        VARIANT PARAMS ...               sustained inserts: batches of 500 from 4 writers, flat out
  run.py w2        VARIANT PARAMS ...               writes at a fixed rate + Q1..Q5 at a fixed rate
  run.py r1        VARIANT PARAMS ...               delete everything older than 2 years, probing Q1 meanwhile

Every timed operation is appended to --raw (CSV). Each phase prints one JSON line with its summary.
Latency is what the client sees: request sent -> every row received. Rows are fetched in full but decoded as
little as each driver allows (raw BSON for MongoDB; jsonb left as text for Postgres), so Python's own
speed matters as little as possible. Writes are durable on both engines: Postgres commits each batch
(synchronous_commit on, the default), MongoDB acknowledges after the journal (j: true).
"""
import argparse
import csv
import io
import json
import math
import multiprocessing as mp
import os
import queue
import random
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

READ_QUERIES = ["Q1", "Q1_page200", "Q1_keyset", "Q2", "Q3", "Q4", "Q5", "Q6", "Q7", "Q8"]
MIXED_QUERIES = ["Q1", "Q2", "Q3", "Q4", "Q5"]          # W2's reads
PG_COLUMNS = ["created_at", "store_id", "item_id", "sku_id", "actor_id", "channel", "reason", "ref_type",
              "ref_id", "stock_delta", "stock_after", "price_cents", "price_delta_cents", "cost_cents",
              "cost_delta_cents", "attributes", "event_id"]
ENGINE_HOST = {"M1": "mongo", "M2": "mongo", "M3": "mongo", "P1": "postgres", "T1": "timescale", "T2": "timescale"}


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def now():
    return time.perf_counter()


def pct(values, q):
    """Nearest-rank percentile (q in 0..100)."""
    if not values:
        return None
    v = sorted(values)
    return round(v[max(0, math.ceil(q / 100 * len(v)) - 1)], 2)


def stats(ms):
    return {"n": len(ms), "p50_ms": pct(ms, 50), "p95_ms": pct(ms, 95), "p99_ms": pct(ms, 99),
            "max_ms": round(max(ms), 2) if ms else None}


class Cgroup:
    """CPU and disk use of the database container, from its cgroup (mounted read-only into this container)."""
    def __init__(self):
        self.path = os.environ.get("DB_CGROUP", "")

    def read(self):
        try:
            with open(os.path.join(self.path, "cpu.stat")) as f:
                cpu = next(int(l.split()[1]) for l in f if l.startswith("usage_usec"))
            r = w = 0
            with open(os.path.join(self.path, "io.stat")) as f:
                for line in f:
                    for kv in line.split()[1:]:
                        k, _, v = kv.partition("=")
                        r += int(v) if k == "rbytes" else 0
                        w += int(v) if k == "wbytes" else 0
            return cpu, r, w
        except (OSError, StopIteration, ValueError):
            return None

    def delta(self, before, seconds):
        after = self.read()
        if not before or not after:
            return {}
        cpu = (after[0] - before[0]) / 1e6
        return {"db_cpu_seconds": round(cpu, 2), "db_avg_cpu_cores": round(cpu / seconds, 2) if seconds else None,
                "db_disk_read_mb": round((after[1] - before[1]) / 1e6, 1),
                "db_disk_write_mb": round((after[2] - before[2]) / 1e6, 1)}


# ---------------------------------------------------------------------------------------------------- engines

class Sql:
    def __init__(self, variant):
        import psycopg
        from psycopg.types.json import set_json_loads
        self.variant = variant
        self.conn = psycopg.connect(host=ENGINE_HOST[variant], dbname="potato", user="postgres",
                                    password="potato", autocommit=True)
        set_json_loads(lambda b: b, self.conn)          # leave jsonb as text: don't time Python's json parser

    def rows(self, sql, args):
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return len(cur.fetchall())

    def query(self, q, p):
        t = "SELECT * FROM inventory_events WHERE "
        if q == "Q1":
            return self.rows(t + "store_id = %s AND item_id = %s ORDER BY created_at DESC LIMIT 25",
                             (p["store_id"], p["item_id"]))
        if q == "Q1_page200":
            return self.rows(t + "store_id = %s AND item_id = %s ORDER BY created_at DESC LIMIT 25 OFFSET %s",
                             (p["store_id"], p["item_id"], p["offset"]))
        if q == "Q1_keyset":
            return self.rows(t + "store_id = %s AND item_id = %s AND created_at < %s "
                             "ORDER BY created_at DESC LIMIT 25", (p["store_id"], p["item_id"], ts(p["before"])))
        if q == "Q2":
            return self.rows(t + "store_id = %s AND sku_id = %s ORDER BY created_at DESC LIMIT 25",
                             (p["store_id"], p["sku_id"]))
        if q == "Q3":
            return self.rows(t + "store_id = %s AND actor_id = %s AND created_at >= %s AND created_at < %s "
                             "ORDER BY created_at DESC", (p["store_id"], p["actor_id"], ts(p["from"]), ts(p["to"])))
        if q == "Q4":
            return self.rows(t + "store_id = %s AND ref_type = %s AND ref_id = %s ORDER BY created_at",
                             (p["store_id"], p["ref_type"], p["ref_id"]))
        if q == "Q5":
            return self.rows(t + "store_id = %s AND created_at >= %s AND created_at < %s "
                             "ORDER BY created_at LIMIT 100", (p["store_id"], ts(p["from"]), ts(p["to"])))
        if q == "Q6":
            return self.rows(t + "reason = %s AND created_at >= %s AND created_at < %s",
                             (p["reason"], ts(p["from"]), ts(p["to"])))
        if q == "Q7":
            if self.variant == "T2":    # T2 answers from its daily continuous aggregate
                return self.rows(
                    "SELECT day, -sum(units) FILTER (WHERE reason = 'sale') AS sold, "
                    "sum(units) FILTER (WHERE reason = 'restock') AS restocked FROM inventory_daily "
                    "WHERE store_id = %s AND day >= %s AND day < %s AND reason IN ('sale', 'restock') "
                    "GROUP BY day ORDER BY day", (p["store_id"], ts(p["from"]), ts(p["to"])))
            return self.rows(
                "SELECT date_trunc('day', created_at, 'UTC') AS day, "
                "-sum(stock_delta) FILTER (WHERE reason = 'sale') AS sold, "
                "sum(stock_delta) FILTER (WHERE reason = 'restock') AS restocked FROM inventory_events "
                "WHERE store_id = %s AND created_at >= %s AND created_at < %s AND reason IN ('sale', 'restock') "
                "GROUP BY 1 ORDER BY 1", (p["store_id"], ts(p["from"]), ts(p["to"])))
        if q == "Q8":
            return self.rows(t + "created_at >= %s AND created_at < %s", (ts(p["from"]), ts(p["to"])))
        raise ValueError(q)

    def check(self):
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM inventory_events")
            rows = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM pg_extension WHERE extname = 'timescaledb'")
            if cur.fetchone()[0]:
                cur.execute("SELECT compression_enabled FROM timescaledb_information.hypertables "
                            "WHERE hypertable_name = 'inventory_events'")
                r = cur.fetchone()
                kind = None if r is None else ("T2" if r[0] else "T1")
            else:
                kind = "P1"
        return rows, kind

    @staticmethod
    def batch(events):
        buf = io.StringIO()
        w = csv.writer(buf, lineterminator="\n")
        for e in events:
            a = dict(e)
            if a["attributes"] is not None:
                a["attributes"] = json.dumps(a["attributes"], separators=(",", ":"))
            w.writerow([a[c] for c in PG_COLUMNS])
        return buf.getvalue().encode()

    def insert(self, payload):
        with self.conn.cursor() as cur:
            with cur.copy(f"COPY inventory_events ({','.join(PG_COLUMNS)}) FROM STDIN WITH (FORMAT csv)") as cp:
                cp.write(payload)

    def retention(self, cutoff):
        """Returns rows deleted. P1: one DELETE. T1/T2: drop whole chunks, then delete the rest of the
        chunk that straddles the cutoff (7-day chunks don't line up with it)."""
        with self.conn.cursor() as cur:
            if self.variant == "P1":
                cur.execute("DELETE FROM inventory_events WHERE created_at < %s", (cutoff,))
                return cur.rowcount, {}
            cur.execute("SELECT count(*) FROM drop_chunks('inventory_events', older_than => %s::timestamptz)",
                        (cutoff,))
            chunks = cur.fetchone()[0]
            cur.execute("DELETE FROM inventory_events WHERE created_at < %s", (cutoff,))
            return None, {"chunks_dropped": chunks, "rows_deleted_from_partial_chunk": cur.rowcount}

    def count_older(self, cutoff):
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM inventory_events WHERE created_at < %s", (cutoff,))
            return cur.fetchone()[0]


class Mongo:
    def __init__(self, variant):
        from bson.raw_bson import RawBSONDocument
        from pymongo import MongoClient
        from pymongo.write_concern import WriteConcern
        self.variant = variant
        self.client = MongoClient(ENGINE_HOST[variant], document_class=RawBSONDocument, uuidRepresentation="standard")
        self.coll = self.client.potato.get_collection(
            "inventory_events", write_concern=WriteConcern(w=1, j=True))
        self.store = "meta.store_id" if variant == "M3" else "store_id"

    @staticmethod
    def rows(cursor):
        return sum(1 for _ in cursor)

    def query(self, q, p):
        c, s = self.coll, self.store
        if q == "Q1":
            return self.rows(c.find({s: p["store_id"], "item_id": p["item_id"]}).sort("created_at", -1).limit(25))
        if q == "Q1_page200":
            return self.rows(c.find({s: p["store_id"], "item_id": p["item_id"]})
                             .sort("created_at", -1).skip(p["offset"]).limit(25))
        if q == "Q1_keyset":
            return self.rows(c.find({s: p["store_id"], "item_id": p["item_id"], "created_at": {"$lt": ts(p["before"])}})
                             .sort("created_at", -1).limit(25))
        if q == "Q2":
            return self.rows(c.find({s: p["store_id"], "sku_id": p["sku_id"]}).sort("created_at", -1).limit(25))
        if q == "Q3":
            return self.rows(c.find({s: p["store_id"], "actor_id": p["actor_id"],
                                     "created_at": {"$gte": ts(p["from"]), "$lt": ts(p["to"])}}).sort("created_at", -1))
        if q == "Q4":
            return self.rows(c.find({s: p["store_id"], "ref.type": p["ref_type"], "ref.id": p["ref_id"]})
                             .sort("created_at", 1))
        if q == "Q5":
            return self.rows(c.find({s: p["store_id"], "created_at": {"$gte": ts(p["from"]), "$lt": ts(p["to"])}})
                             .sort("created_at", 1).limit(100))
        if q == "Q6":
            return self.rows(c.find({"reason": p["reason"], "created_at": {"$gte": ts(p["from"]), "$lt": ts(p["to"])}}))
        if q == "Q7":
            return self.rows(c.aggregate([
                {"$match": {s: p["store_id"], "created_at": {"$gte": ts(p["from"]), "$lt": ts(p["to"])},
                            "reason": {"$in": ["sale", "restock"]}}},
                {"$group": {"_id": {"$dateTrunc": {"date": "$created_at", "unit": "day", "timezone": "UTC"}},
                            "sold": {"$sum": {"$cond": [{"$eq": ["$reason", "sale"]},
                                                        {"$multiply": ["$stock.delta", -1]}, 0]}},
                            "restocked": {"$sum": {"$cond": [{"$eq": ["$reason", "restock"]}, "$stock.delta", 0]}}}},
                {"$sort": {"_id": 1}}]))
        if q == "Q8":
            return self.rows(c.find({"created_at": {"$gte": ts(p["from"]), "$lt": ts(p["to"])}}))
        raise ValueError(q)

    def check(self):
        db = self.client.potato
        info = db.command("listCollections", filter={"name": "inventory_events"})["cursor"]["firstBatch"]
        if not info:
            return 0, None
        if "timeseries" in dict(info[0]).get("options", {}):
            kind = "M3"
        else:
            kind = "M1" if len(list(self.coll.list_indexes())) == 1 else "M2"
        return self.coll.count_documents({}), kind

    def batch(self, events):
        from bson import encode
        from bson.binary import Binary
        from bson.raw_bson import RawBSONDocument
        out = []
        for e in events:
            d = {"created_at": ts(e["created_at"])}
            if self.variant == "M3":
                d["meta"] = {"store_id": e["store_id"]}
            else:
                d["store_id"] = e["store_id"]
            d["item_id"] = e["item_id"]
            for k in ("sku_id", "actor_id"):
                if e[k] is not None:
                    d[k] = e[k]
            d["channel"], d["reason"] = e["channel"], e["reason"]
            if e["ref_type"] is not None:
                d["ref"] = {"type": e["ref_type"], "id": e["ref_id"]}
            d["stock"] = {"delta": e["stock_delta"], "after": e["stock_after"]}
            d["price"] = {"cents": e["price_cents"], "delta_cents": e["price_delta_cents"],
                          "cost_cents": e["cost_cents"], "cost_delta_cents": e["cost_delta_cents"]}
            if e["attributes"] is not None:
                d["attributes"] = e["attributes"]
            d["event_id"] = Binary.from_uuid(uuid.UUID(e["event_id"]))
            out.append(RawBSONDocument(encode(d)))         # encoded before timing, like the CSV for Postgres
        return out

    def insert(self, payload):
        self.coll.insert_many(payload, ordered=True)       # in order: see loaders/load.sh (M3 buckets)

    def retention(self, cutoff):
        r = self.coll.delete_many({"created_at": {"$lt": cutoff}})
        return r.deleted_count, {}

    def count_older(self, cutoff):
        return self.coll.count_documents({"created_at": {"$lt": cutoff}})


def engine(variant):
    return Mongo(variant) if variant.startswith("M") else Sql(variant)


# ---------------------------------------------------------------------------------------------------- helpers

class Raw:
    """Appends every timed operation to the raw CSV."""
    def __init__(self, path, variant, phase):
        self.path, self.variant, self.phase = path, variant, phase
        self.lock = threading.Lock()
        self.rows = []

    def add(self, op, index, ms, rows):
        with self.lock:
            self.rows.append((self.variant, self.phase, op, index, round(ms, 3), rows))

    def flush(self):
        new = not os.path.exists(self.path) or os.path.getsize(self.path) == 0
        with open(self.path, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["variant", "phase", "op", "param", "ms", "rows"])
            w.writerows(self.rows)
        self.rows = []


def emit(obj):
    print(json.dumps(obj), flush=True)


def timed(fn):
    t0 = now()
    r = fn()
    return (now() - t0) * 1000, r


def new_events(params, writer, writers, count, start_seq, seed):
    """Fresh events for the write tests: copies of sampled real events (none of them used by a query), with
    new ids, new references (a new order, delivery... each) and timestamps after the dataset's end, each
    writer's in time order."""
    rng = random.Random(f"{seed}:{writer}:{start_seq}")
    templates = params["templates"]
    base = ts(params["end"])
    out = []
    for j in range(count):
        e = dict(rng.choice(templates))
        seq = start_seq + j * writers + writer
        e["created_at"] = (base + timedelta(milliseconds=seq)).isoformat().replace("+00:00", "Z")
        e["event_id"] = str(uuid.UUID(int=rng.getrandbits(128), version=4))
        if e["ref_type"] is not None:
            e["ref_id"] = 1_000_000_000 + seq     # far above the dataset's ids, still a 4-byte int
        out.append(e)
    return out


# ---------------------------------------------------------------------------------------------------- phases

def do_check(a, params):
    rows, kind = engine(a.variant).check()
    ok = rows == params["events"] and kind == a.variant
    emit({"phase": "check", "variant": a.variant, "found": kind, "rows": rows, "expected_rows": params["events"],
          "ok": ok})
    sys.exit(0 if ok else 1)


def do_reads(a, params):
    eng, cg = engine(a.variant), Cgroup()
    out = {}
    for q in (a.queries.split(",") if a.queries else READ_QUERIES):
        plist = params[q]
        if not plist:
            out[q] = {"n": 0, "skipped": "no parameters"}
            continue
        raw = Raw(a.raw, a.variant, a.mode)
        t_end = now() + a.warmup_seconds           # warm-up: every parameter set once (or until the time cap)
        for p in plist:
            eng.query(q, p)
            if now() > t_end:
                break
        ms, rows, i = [], set(), 0
        c0, t0 = cg.read(), now()
        while i < a.runs and (i < a.min_runs or now() - t0 < a.budget_seconds):
            idx = i % len(plist)
            m, n = timed(lambda: eng.query(q, plist[idx]))
            raw.add(q, idx, m, n)
            ms.append(m)
            rows.add(n)
            i += 1
        out[q] = {**stats(ms), "rows_min": min(rows), "rows_max": max(rows), **cg.delta(c0, now() - t0)}
        raw.flush()
        print(f"  {a.mode:4} {q:10} n={len(ms):3}  p50 {out[q]['p50_ms']:>9} ms  p99 {out[q]['p99_ms']:>9} ms"
              f"  rows {min(rows)}..{max(rows)}", file=sys.stderr, flush=True)
    emit({"phase": a.mode, "queries": out})


def do_read_once(a, params):
    if not params[a.query]:
        emit({"phase": a.mode, "query": a.query, "skipped": "no parameters"})
        return
    eng = engine(a.variant)
    if a.variant.startswith("M"):
        eng.client.admin.command("ping")         # connect first: time the query, not the connection
    else:
        eng.conn.execute("SELECT 1")
    p = params[a.query][a.index % len(params[a.query])]
    m, n = timed(lambda: eng.query(a.query, p))
    raw = Raw(a.raw, a.variant, a.mode)
    raw.add(a.query, a.index % len(params[a.query]), m, n)
    raw.flush()
    emit({"phase": a.mode, "query": a.query, "ms": round(m, 2), "rows": n})


def writer_proc(variant, params, writer, writers, batches, batch_size, start_seq, seed, interval, give_up, barrier,
                results):
    """One writer: builds its batches first (untimed), waits until every writer is ready, then sends them,
    flat out (interval 0) or one every `interval` seconds. With give_up (seconds), batches not sent by then
    are dropped and counted: a database that can't keep up ends the phase instead of running on."""
    eng = engine(variant)
    payloads = []
    for b in range(batches):
        ev = new_events(params, writer, writers, batch_size, start_seq + b * batch_size * writers, seed)
        payloads.append(eng.batch(ev))
    barrier.wait()
    t_start = time.time()
    lat, dropped = [], 0
    for b, payload in enumerate(payloads):
        if give_up and time.time() > t_start + give_up:
            dropped = len(payloads) - b
            break
        if interval:
            due = t_start + b * interval
            while time.time() < due:
                time.sleep(0.0005)
            sched = due
        else:
            sched = time.time()
        eng.insert(payload)
        lat.append((time.time() - sched) * 1000)     # from when it was due: a writer that falls behind shows it
    results.put((writer, t_start, time.time(), lat, dropped))


def run_writers(a, params, batches, interval, start_seq, seed, give_up=0):
    """Starts the writers; returns once all of them have built their batches and are about to send."""
    ctx = mp.get_context("fork")
    results = ctx.Queue()
    barrier = ctx.Barrier(a.writers + 1)
    procs = [ctx.Process(target=writer_proc, args=(a.variant, params, w, a.writers, batches, a.batch, start_seq,
                                                    seed, interval, give_up, barrier, results)) for w in range(a.writers)]
    for p in procs:
        p.start()
    barrier.wait()
    return procs, results


def collect_writers(procs, results, n):
    out = [results.get() for _ in range(n)]
    for p in procs:
        p.join()
    return out


def do_w1(a, params):
    cg = Cgroup()
    batches = a.events // (a.batch * a.writers)
    procs, results = run_writers(a, params, batches, 0, 0, a.seed)
    c0 = cg.read()
    res = collect_writers(procs, results, a.writers)
    t0, t1 = min(r[1] for r in res), max(r[2] for r in res)
    lat = [x for r in res for x in r[3]]
    raw = Raw(a.raw, a.variant, "W1")
    for w, _, _, l, _ in res:
        for m in l:
            raw.add("insert_batch", w, m, a.batch)
    raw.flush()
    events = batches * a.batch * a.writers
    emit({"phase": "W1", "events": events, "writers": a.writers, "batch": a.batch, "seconds": round(t1 - t0, 2),
          "events_per_second": round(events / (t1 - t0)), "batch_latency": stats(lat), **cg.delta(c0, t1 - t0)})


def reader_engines(a, params, queries):
    """One connection per reader thread, each warmed up with every query once (untimed), so the timed reads
    don't pay for a new connection's first queries (Postgres loads table metadata per connection)."""
    engines = [engine(a.variant) for _ in range(a.reader_threads)]
    for e in engines:
        for q in queries:
            e.query(q, params[q][0])
    return engines


def reader_loop(a, params, queries, rate, stop, raw, label=None, engines=None):
    """Open-loop reads: query k is due at start + k / rate whatever happened before it, and its latency is
    counted from when it was due, so a slow database can't hide its queueing (no coordinated omission).
    A query that fails (e.g. a deadlock) counts as an error; one still waiting `a.drain_seconds` after the
    phase ends is dropped and counted, so a database that can't keep up ends the phase instead of running on.
    Returns {query: {"ms": [...], "errors": n, "dropped": n}}."""
    jobs = queue.Queue()
    out = {q: {"ms": [], "errors": 0, "dropped": 0} for q in queries}
    lock = threading.Lock()
    give_up = [None]                              # set when the phase ends

    engines = engines or reader_engines(a, params, queries)

    def worker(eng):
        while True:
            job = jobs.get()
            if job is None:
                return
            due, q, idx = job
            if give_up[0] and time.time() > give_up[0]:
                with lock:
                    out[q]["dropped"] += 1
                continue
            delay = due - time.time()
            if delay > 0:
                time.sleep(delay)
            try:
                eng.query(q, params[q][idx])
            except Exception as ex:                # noqa: BLE001 - any failure is a data point here
                with lock:
                    out[q]["errors"] += 1
                raw.add((label or q) + ":error:" + type(ex).__name__, idx, (time.time() - due) * 1000, 0)
                continue
            m = (time.time() - due) * 1000
            with lock:
                out[q]["ms"].append(m)
            raw.add(label or q, idx, m, 0)

    threads = [threading.Thread(target=worker, args=(e,), daemon=True) for e in engines]
    for t in threads:
        t.start()
    t0, k = time.time(), 0
    while not stop():
        due = t0 + k / rate
        q = queries[k % len(queries)]
        jobs.put((due, q, (k // len(queries)) % len(params[q])))
        k += 1
        time.sleep(max(0.0, due - time.time()))
    give_up[0] = time.time() + a.drain_seconds
    for _ in threads:
        jobs.put(None)
    for t in threads:
        t.join()
    return out


def read_stats(r):
    return {**stats(r["ms"]), "errors": r["errors"], "dropped": r["dropped"]}


def do_w2(a, params):
    cg = Cgroup()
    batches = max(1, int(a.seconds * a.write_rate / (a.batch * a.writers)))
    interval = a.batch * a.writers / a.write_rate
    readers = reader_engines(a, params, MIXED_QUERIES)       # ready before any write is sent
    procs, results = run_writers(a, params, batches, interval, a.w1_events, a.seed + 1, a.seconds + a.drain_seconds)
    raw = Raw(a.raw, a.variant, "W2")
    c0, t0 = cg.read(), time.time()
    end_at = t0 + a.seconds
    lat = reader_loop(a, params, MIXED_QUERIES, a.read_rate, lambda: time.time() >= end_at, raw, engines=readers)
    res = collect_writers(procs, results, a.writers)
    t1 = time.time()
    wlat = [x for r in res for x in r[3]]
    for w, _, _, l, _ in res:
        for m in l:
            raw.add("insert_batch", w, m, a.batch)
    raw.flush()
    dropped = sum(r[4] for r in res)
    events = (batches * a.writers - dropped) * a.batch
    wsec = max(r[2] for r in res) - min(r[1] for r in res)
    emit({"phase": "W2", "seconds": round(t1 - t0, 1), "target_write_events_per_second": a.write_rate,
          "write_events_per_second": round(events / wsec), "batches_dropped": dropped,
          "batch_latency": stats(wlat),
          "target_reads_per_second": a.read_rate, "reads": {q: read_stats(v) for q, v in lat.items()},
          "reads_all": read_stats({"ms": [x for v in lat.values() for x in v["ms"]],
                                  "errors": sum(v["errors"] for v in lat.values()),
                                  "dropped": sum(v["dropped"] for v in lat.values())}), **cg.delta(c0, t1 - t0)})


def do_r1(a, params):
    cg = Cgroup()
    eng = engine(a.variant)
    cutoff = ts(params["R1"]["older_than"])
    older = eng.count_older(cutoff)               # untimed: what the delete has to remove
    raw = Raw(a.raw, a.variant, "R1")
    probes = reader_engines(a, params, ["Q1"])
    done = threading.Event()
    box = {}

    def probe():
        box["lat"] = reader_loop(a, params, ["Q1"], a.probe_rate, done.is_set, raw, "Q1_during_delete", probes)

    th = threading.Thread(target=probe)
    th.start()
    time.sleep(2)                                 # a baseline of probes before the delete starts
    c0, t0, attempts = cg.read(), now(), 0
    while True:                                   # dropping chunks under concurrent reads can deadlock: retry
        attempts += 1
        try:
            deleted, extra = eng.retention(cutoff)
            break
        except Exception as ex:                    # noqa: BLE001
            if attempts >= 10:                    # record it rather than lose the rest of the results
                deleted, extra = None, {"failed": f"{type(ex).__name__} on all {attempts} attempts"}
                break
            print(f"  R1 attempt {attempts} failed ({type(ex).__name__}), retrying", file=sys.stderr, flush=True)
    extra["attempts"] = attempts
    secs = now() - t0
    usage = cg.delta(c0, secs)                    # the delete itself (plus the probes running meanwhile)
    done.set()
    th.join()
    raw.flush()
    emit({"phase": "R1", "older_than": params["R1"]["older_than"], "rows_older": older,
          "rows_deleted": deleted if deleted is not None else older, **extra, "seconds": round(secs, 2),
          "q1_during": read_stats(box["lat"]["Q1"]), **usage})


def do_summarize(a, params):
    """One result file: run metadata + every phase's summary + cold-read stats computed from the raw CSV."""
    meta = json.load(open(a.meta))
    phases = {}
    with open(a.phases) as f:
        for line in f:
            if line.strip():
                d = json.loads(line)
                phases.setdefault(d["phase"], d)
    cold = {}
    if os.path.exists(a.raw):
        with open(a.raw, newline="") as f:
            for r in csv.DictReader(f):
                if r["phase"] == "cold":
                    c = cold.setdefault(r["op"], {"ms": [], "rows": []})
                    c["ms"].append(float(r["ms"]))
                    c["rows"].append(int(r["rows"]))
    out = {**meta,
           "reads_warm": phases.get("warm", {}).get("queries", {}),
           "reads_cold": {q: {**stats(c["ms"]), "rows_min": min(c["rows"]), "rows_max": max(c["rows"])}
                          for q, c in cold.items()},
           "W1": {k: v for k, v in phases.get("W1", {}).items() if k != "phase"},
           "W2": {k: v for k, v in phases.get("W2", {}).items() if k != "phase"},
           "R1": {k: v for k, v in phases.get("R1", {}).items() if k != "phase"}}
    with open(a.out, "w") as f:
        json.dump(out, f, indent=1)
        f.write("\n")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", choices=["check", "reads", "read-once", "w1", "w2", "r1", "summarize"])
    p.add_argument("variant", type=str.upper, choices=sorted(ENGINE_HOST))
    p.add_argument("params")
    p.add_argument("--raw", default="/dev/null")
    p.add_argument("--mode", default="warm")
    p.add_argument("--queries", help="comma-separated subset of " + ",".join(READ_QUERIES))
    p.add_argument("--runs", type=int, default=30, help="timed runs per query (reads)")
    p.add_argument("--min-runs", type=int, default=5, help="...at least, even past the time budget")
    p.add_argument("--budget-seconds", type=float, default=120, help="stop timing a query after this long")
    p.add_argument("--warmup-seconds", type=float, default=60, help="cap on a query's warm-up")
    p.add_argument("--query")
    p.add_argument("--index", type=int, default=0)
    p.add_argument("--writers", type=int, default=4)
    p.add_argument("--batch", type=int, default=500)
    p.add_argument("--events", type=int, default=1_000_000, help="W1: events to insert")
    p.add_argument("--w1-events", type=int, default=1_000_000, help="W2 continues after W1's timestamps")
    p.add_argument("--seconds", type=float, default=60, help="W2 duration")
    p.add_argument("--write-rate", type=int, default=5000, help="W2: events/s")
    p.add_argument("--read-rate", type=float, default=20, help="W2: reads/s")
    p.add_argument("--probe-rate", type=float, default=10, help="R1: Q1 probes/s")
    p.add_argument("--reader-threads", type=int, default=8)
    p.add_argument("--drain-seconds", type=float, default=30,
                   help="W2/R1: reads still queued this long after the phase ends are dropped")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--phases", help="summarize: the phases' JSON lines")
    p.add_argument("--meta", help="summarize: run metadata (JSON file)")
    p.add_argument("--out", help="summarize: result file")
    a = p.parse_args()
    params = json.load(open(a.params))
    {"check": do_check, "reads": do_reads, "read-once": do_read_once, "w1": do_w1, "w2": do_w2, "r1": do_r1,
     "summarize": do_summarize}[a.command](a, params)


if __name__ == "__main__":
    main()
