# 001: Activity logs: MongoDB vs TimescaleDB

> Fill in last.

## Background

This is inspired by a real migration I worked on. An e-commerce platform was moving from a monolith to
microservices, and the services' activity logs ended up in one big MongoDB store. It grew to roughly 300 GB and
queries got slow, so the logs were moved to TimescaleDB. I helped with the migration but left before seeing
whether it paid off: faster queries? lower cloud bill?

This experiment rebuilds that *kind* of system from scratch to find out: a fictional multi-store retail
inventory ledger with synthetic data. No code, schema, data or numbers from that company are used.

## Questions

1. **Query latency**: how fast are typical history and reporting queries on each engine?
2. **Ingest**: how many events/sec can each one take while staying responsive?
3. **Storage**: how many GB does the same dataset take? (This is most of the cloud cost.)
4. **Retention**: what does deleting years-old events cost?
5. **The uncomfortable one: was it the database, or the data model?** Would a well-indexed
   MongoDB (or a MongoDB time-series collection) have fixed it without a migration?

## Hypothesis

_Edit before running, then freeze._

- H1: TimescaleDB with compression uses **5×+ less disk** than a regular MongoDB collection.
- H2: For one item's history (Q1), well-indexed MongoDB (M2) is about as fast as TimescaleDB.
  The original slowness was mostly **missing indexes**.
- H3: For reporting over months (Q7), TimescaleDB wins clearly, and continuous aggregates win by orders of magnitude.
- H4: Retention: `drop_chunks` takes milliseconds; `deleteMany` takes minutes and hurts live traffic.
- H5: Plain PostgreSQL (P1) gets most of TimescaleDB's read gains; compression and retention are where Timescale pulls ahead.
- H6: Deep page-number pagination (page 200) is 10×+ slower than "continue after the last row" on every engine.

## Resources

| Component | Lab size | vCPU | RAM | ≈ AWS | ≈ Azure | ≈ Google Cloud | ≈ DigitalOcean |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Database under test (one at a time) | `medium` | 2 | 4 GB | t3.medium | B2s | e2-medium | Basic 2 vCPU / 4 GB |
| Benchmark client | separate machine | | | | | | |

Database memory settings follow the usual rules for a 4 GB server: MongoDB WiredTiger cache 2 GB; Postgres/Timescale
`shared_buffers=1GB`, `effective_cache_size=3GB`, `work_mem=32MB`.

The cost-model runs repeat the mixed workload at `xs`, `s1`, `small` and `medium`
(see [instance sizes](../../README.md#instance-sizes)).

## Data model

One event = stock moved or a price changed, in one of ~2,000 stores (tenants).

| Field | Example | Notes |
| --- | --- | --- |
| `created_at` | `2026-11-30T17:01:44.902Z` | when it happened (ms) |
| `store_id` | `412` | power-law: the biggest store produces ~14% of events, most stores very few; stores join over time |
| `item_id`, `sku_id` | `30118`, `301180` | `sku_id` (size/colour variant) is empty for item-level price changes |
| `actor_id` | `2111` | staff member; empty for automated changes (web orders, marketplace, sync) |
| `channel` | `pos` | web · pos · marketplace · api · import · system |
| `reason` | `sale` | sale · return · restock · adjustment · transfer · price_change · reserve · release · count |
| `ref_type`, `ref_id` | `order`, `59999997` | what caused it: order · purchase_order · batch · transfer · count_session |
| `stock_delta`, `stock_after` | `-1`, `0` | |
| `price_cents`, `price_delta_cents`, `cost_cents`, `cost_delta_cents` | `7843`, `0`, `4313`, `0` | |
| `attributes` | `{"size":"S","color":"black"}` | small, varies per SKU, sometimes empty |
| `event_id` | UUID | lets a retried insert batch be detected |

Each engine stores it in its natural shape: **MongoDB** as a nested document (`ref`, `stock`, `price` sub-objects,
binary UUID), **Postgres/Timescale** as typed columns plus `jsonb` for `attributes`.
Schemas: [`mongo/setup.js`](mongo/setup.js), [`postgres/schema.sql`](postgres/schema.sql),
[`timescale/schema.sql`](timescale/schema.sql), [`timescale/t2-compression.sql`](timescale/t2-compression.sql).

### Synthetic dataset

[`generator/generate.py`](generator/generate.py), Python standard library only:

- **3 years of history by default** (`--years 10` for more), ending 2026-11-30, with **60% yearly growth**,
  so the first year is sparse and the last is busy, like a real business
- Busy afternoons, busier Saturdays, a holiday-season peak, Black Friday and Cyber Monday spikes
- Hot items: a small share of each store's items gets most of the events
- One gzipped NDJSON file per month, plus `manifest.json`
- **Deterministic:** the same seed gives byte-identical files, whatever the number of workers

| Size | Events | Raw JSON | Gzipped | Generation | vs the DB's 4 GB RAM |
| --- | --- | --- | --- | --- | --- |
| S | 10 M | ~3.8 GB | ~0.8 GB | ~1.5 min | about fits |
| M | 50 M | ~19 GB | ~4 GB | ~8 min | ~5× RAM |
| L | 150 M | ~57 GB | ~12 GB | ~23 min | ~14× RAM, the "300 GB" regime |

300 GB isn't the problem by itself. What hurts is the **working set outgrowing RAM**: indexes and hot data no longer
fit in memory, so queries hit disk. The three sizes reproduce that ratio. Generation times were measured with
4 workers at ~110 k events/s.

## Variants

| ID | Engine | Setup | What it represents |
| --- | --- | --- | --- |
| M1 | MongoDB 8 | Regular collection, `_id` index only | "It grew organically": no indexes |
| M2 | MongoDB 8 | Regular collection + compound indexes matching the queries | Fixing Mongo instead of migrating |
| M3 | MongoDB 8 | **Time-series collection** (`metaField: store_id`) | Mongo's own answer to this workload |
| P1 | PostgreSQL 17 | Plain table + the same B-tree indexes | Control: is it Timescale, or just Postgres? |
| T1 | TimescaleDB (PG 17) | Hypertable, 7-day chunks, same indexes | Straight migration |
| T2 | TimescaleDB (PG 17) | T1 + compression (segmented by store) on chunks > 14 days + daily continuous aggregate | Timescale used properly |

### Extra comparisons

- **Free text vs structured fields:** a legacy-style variant keeps "where did this change come from" as one text
  field (e.g. `channel=pos;ref=order:123;actor=2111`) instead of `channel`/`ref_type`/`ref_id`/`actor_id`.
  Searching it needs `LIKE '%…%'` / regex, which no ordinary index helps. The loader derives it from the same data.
- **Page numbers vs keyset pagination:** page 1 vs page 200 with `OFFSET`/`skip` (the database walks past
  everything before), against "the next 25 after this `created_at`".
- **1-day vs 7-day chunks** (TimescaleDB): with years of history, 1-day chunks mean 1,000+ chunks to plan over.

## Workload

| ID | Query / operation | Real-world equivalent |
| --- | --- | --- |
| Q1 | One item's history in one store, newest first, 25 per page (page 1 and page 200) | "History" tab on a product page |
| Q2 | One SKU's history, newest first, 25 per page | Same, for one size/colour |
| Q3 | One staff member's changes between two dates | "What did this person do?" |
| Q4 | Everything caused by one reference (e.g. purchase order 812345) | "Did this delivery get booked in?" |
| Q5 | All events of one store in a date range, 100 per page | CSV / API export |
| Q6 | All `reserve` events across all stores in the last 3 days | Ops report: stuck reservations |
| Q7 | Units sold and restocked per day for one store, last 12 months | Store dashboard chart |
| W1 | Sustained inserts in batches of 500 from 4 writers | Services shipping logs in batches |
| W2 | W1 running + Q1–Q5 at a fixed rate | Production: reads while writes keep flowing |
| R1 | Delete everything older than 2 years | Retention job |

Store, item, SKU, staff and reference IDs for each query are sampled from a fixed, seeded list shared by all
variants, so hot and cold keys hit every engine the same way.

## Metrics

- Per query: p50 / p95 / p99 over ≥ 30 timed runs, **cold** (database restarted, OS cache dropped) and **warm**
- Ingest: events/sec sustained, and p99 insert latency
- Storage: data + index size on disk, per engine (`dbStats` / `pg_total_relation_size` / `hypertable_size`)
- Resources: CPU, RAM and disk I/O of the database container (cAdvisor)
- R1: wall time, and Q1 p99 measured *during* the delete

## Cost model

For each engine, answer two questions:
1. **Storage cost**: GB on disk × the provider's $/GB-month (gp3 EBS, Atlas, RDS, Timescale Cloud).
2. **Compute cost**: the **smallest lab size** that keeps Q1 p95 < 100 ms and Q7 p95 < 1 s under W2,
   priced as its cloud equivalent from the table above.

Use the prices from the providers' pricing pages on the day you write it up, and cite them. The result is a
**direction** ("about 4× cheaper to store"), not an invoice.

## Fairness rules

- Same container limits, same dataset files, same sampled query parameters
- Logically equivalent indexes wherever the engine supports them (M1 is deliberately the exception)
- One engine running at a time; nothing else running except monitoring
- Image tags pinned, and the **digest** recorded in Results

## Running it

Everything goes through [`lab.sh`](lab.sh):

```bash
./lab.sh preview 5                  # look at a few events
./lab.sh generate --size S          # 10 M events (or M / L, or --events N --years 10)
./lab.sh load T2 --size S           # empty database -> load -> indexes -> sizes, all timed
./lab.sh status                     # containers + disk use
./lab.sh down                       # stop, keep data
./lab.sh clean                      # remove containers, volumes, images and generated data
```

Generated data goes to `./data` (ignored by git), or wherever `DATA_DIR` in a local `.lab.env` points.

### How a load works

[`loaders/load.sh`](loaders/load.sh) does the same steps for every variant and saves the timings and sizes to
`results/load/<variant>-<dataset>.json`:

1. **Prepare (untimed).** [`loaders/convert.py`](loaders/convert.py) converts the dataset once into the engine's
   bulk-load format (CSV for Postgres, Extended JSON documents for MongoDB) and caches it next to the dataset.
   Converting during the load would make Python the bottleneck instead of the database.
2. **Fresh database:** the engine's data volume is deleted and the container started; the other engines are stopped.
3. **Bulk load** with each engine's own tool: `COPY` for Postgres/Timescale, `mongoimport` for MongoDB, in
   2 parallel streams (one per vCPU). The clients run in their own containers, outside the database's CPU limit.
4. **Indexes** built after loading ([`postgres/indexes.sql`](postgres/indexes.sql), [`mongo/indexes.js`](mongo/indexes.js)).
5. **`VACUUM ANALYZE`** (Postgres/Timescale) and, for T2, **compression + the daily continuous aggregate**.
6. **Check and measure:** the row count must match the dataset; data and index sizes come from the engine itself
   (`dbStats`, `pg_table_size` / `hypertable_detailed_size`, `pg_database_size`).

## Implementation plan

```
001-activity-logs-mongo-vs-timescale/
  lab.sh                    lifecycle commands                        ✅
  docker-compose.yml        engines with limits, one profile each     ✅
  generator/generate.py     seeded dataset generator                  ✅
  mongo/setup.js, indexes.js            M1 / M2 / M3                  ✅
  postgres/schema.sql, indexes.sql      P1 (indexes shared by T1/T2)  ✅
  timescale/schema.sql      T1 (+ chunk size option)                  ✅
  timescale/t2-compression.sql                                        ✅
  loaders/                  convert once, then timed bulk load        ✅
  bench/                    times Q1–Q7, W1–W2, R1 directly against the DB, writes CSV
  results/                  load/*.json, then benchmark CSVs per variant/size
  img/                      charts
```

Phase 2 (optional): put a small HTTP "history service" in front of each engine and drive it with k6,
so the numbers are end-to-end the way an app would see them.

## Results

_TBD_

## What I got wrong

## Conclusion
