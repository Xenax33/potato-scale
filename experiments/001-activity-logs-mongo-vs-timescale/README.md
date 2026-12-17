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
6. **B-tree vs BRIN:** for "everything in this time window" queries, how does a BRIN index compare with a regular
   B-tree on size, build time and work done? And how much does the order rows land on disk matter?

## Resources

| Component | Lab size | vCPU | RAM | ≈ AWS | ≈ Azure | ≈ Google Cloud | ≈ DigitalOcean |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Database under test (one at a time) | `medium` | 2 | 4 GB | t3.medium | B2s | e2-medium | Basic 2 vCPU / 4 GB |
| Benchmark client | same machine, own container, outside the database's CPU limit | | | | | | |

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
- **B-tree vs BRIN on `created_at`** (Postgres, on the P1 table): see [below](#b-tree-vs-brin).

### B-tree vs BRIN

A **B-tree** (Postgres's default index) keeps one entry per row, sorted, so it can find any time range exactly.
Its cost is size: P1's six B-trees already take more disk than the table itself.

A **BRIN** (Block Range INdex) keeps only the oldest and newest `created_at` of every 128 table pages (1 MB).
For a time range it skips every block range that can't match and reads the rest, throwing away rows outside
the range. It's often around 1000× smaller than a B-tree, and it's said to be ideal for append-only time
data like logs. The catch: it only helps if rows sit on disk roughly in time order. If one block range holds
rows from many months, its min..max covers all of them and nothing gets skipped.

That makes the **load order** part of the test. The loader deals month files round-robin over 2 parallel
streams, so stream A writes January while stream B writes February, and the two months end up mixed on disk.
Three orders are compared:

| Row order | How | Expect on disk |
| --- | --- | --- |
| `jobs2` | `./lab.sh load P1` (default, 2 parallel streams) | two months interleaved |
| `jobs1` | `./lab.sh load P1 --jobs 1` | in time order, the way a live log table grows |
| `clustered` | `./lab.sh compare-indexes --cluster` (rewrites the table sorted by `created_at`) | perfectly in time order |

For each order, [`postgres/compare-indexes.sh`](postgres/compare-indexes.sh) measures **no extra index vs
B-tree vs BRIN** on `created_at`: build time, index size, and what **Q8** has to read (pages touched, from
`EXPLAIN (ANALYZE, BUFFERS)`), plus how ordered the column is (`pg_stats.correlation`: 1 = time order, 0 = random).
Q8 latency (p50/p95/p99) comes from the benchmark runner like every other query.

The other engines have their own version of the same idea: **TimescaleDB** skips whole chunks by time, and
**MongoDB time-series collections** (M3) keep a min/max time per bucket. Neither has BRIN itself.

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
| Q8 | Every event across all stores on one day (default Black Friday, 2026-11-27) | Daily audit export, B-tree vs BRIN |
| W1 | Sustained inserts in batches of 500 from 4 writers | Services shipping logs in batches |
| W2 | Writes at a fixed 5,000 events/s + Q1–Q5 at 20/s, for 60 s | Production: reads while writes keep flowing |
| R1 | Delete everything older than 2 years, while Q1 runs 10 times/s | Retention job |

Store, item, SKU, staff and reference IDs for each query are sampled from a fixed, seeded list shared by all
variants, so hot and cold keys hit every engine the same way.

## Metrics

- Per query: p50 / p95 / p99, **warm** (30 timed runs after a warm-up) and **cold** (10 runs, each right after a
  database restart with the OS page cache dropped)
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
./lab.sh load P1 && ./lab.sh compare-indexes   # B-tree vs BRIN, rows as loaded by 2 streams
./lab.sh load P1 --jobs 1 && ./lab.sh compare-indexes            # ... rows in time order
./lab.sh compare-indexes --cluster  # ... rows sorted by CLUSTER (changes P1: reload before benchmarking it)
./lab.sh load T2 && ./lab.sh bench T2   # query benchmark on a freshly loaded variant (changes its data)
./lab.sh status                     # containers + disk use
./lab.sh down                       # stop, keep data
./lab.sh clean                      # remove containers, volumes, images and generated data
```

Generated data goes to `./data` (ignored by git), or wherever `DATA_DIR` in a local `.lab.env` points.

### How a load works

[`loaders/load.sh`](loaders/load.sh) does the same steps for every variant and saves the timings and sizes to
`results/load/<variant>-<dataset>.json`:

1. **Prepare (untimed).** [`loaders/convert.py`](loaders/convert.py) converts the dataset once into the engine's
   bulk-load format (CSV for Postgres, BSON documents for MongoDB) and caches it next to the dataset.
   Converting during the load would make Python the bottleneck instead of the database.
2. **Fresh database:** the engine's data volume is deleted and the container started; the other engines are stopped.
3. **Bulk load** with each engine's own tool: `COPY` for Postgres/Timescale, `mongorestore` for MongoDB, in
   2 parallel streams (one per vCPU). The clients run in their own containers, outside the database's CPU limit.
   Both tools pass the data through to the server, which does the parsing. (A first try used `mongoimport`
   with JSON: it took ~3 CPU cores on the client to parse JSON while `mongod` used ~0.5, so it measured
   mongoimport rather than MongoDB.) Both insert in file order (`--maintainInsertionOrder` for mongorestore):
   unordered inserts made the M3 time-series collection reopen buckets and use ~4x the CPU for the same data.
4. **Indexes** built after loading ([`postgres/indexes.sql`](postgres/indexes.sql), [`mongo/indexes.js`](mongo/indexes.js)).
5. **`VACUUM ANALYZE`** (Postgres/Timescale) and, for T2, **compression + the daily continuous aggregate**.
6. **Check and measure:** the row count must match the dataset; data and index sizes come from the engine itself
   (`dbStats`, `pg_table_size` / `hypertable_detailed_size`, `pg_database_size`).

### How the benchmark works

[`bench/bench.sh`](bench/bench.sh) runs on a freshly loaded variant (`./lab.sh load T2 && ./lab.sh bench T2`; it checks the
row count first). The client is Python with the official drivers (psycopg 3, PyMongo) in its own container
([`bench/Dockerfile`](bench/Dockerfile)), outside the database's CPU limit. Steps, in this order:

1. **Parameters (once per dataset, untimed).** [`bench/params.py`](bench/params.py) samples ~5,000 events from the
   dataset with a fixed seed and takes each query's 30 parameter sets from them, so busy stores and hot items come up
   as often as in real traffic. Q1 page 200 uses the busiest items, since it needs 5,000+ events. Saved to
   `results/bench/params-<dataset>.json`, and every variant uses the same file.
2. **Cold reads.** Before each run the database is restarted and the OS page cache dropped, so the data comes from
   disk. 10 runs per query. (Dropping the cache needs root; bench.sh does it from a privileged container.)
3. **Warm reads.** Every parameter set once untimed, then 30 timed runs per query. A query still going after 120 s
   of timed runs stops there (with at least 5).
4. **W1, ingest.** 1 M new events in batches of 500 from 4 writers, as fast as they go. The events are copies of
   sampled events that no query uses, with new ids, new references and timestamps after the dataset ends. Batches
   are built before the clock starts. Every batch is one durable write: a `COPY` that commits on Postgres,
   `insert_many` with `j: true` (wait for the journal) on MongoDB.
5. **W2, reads under writes.** 60 s of writes at a fixed 5,000 events/s while Q1–Q5 run at 20/s. Reads are
   open-loop: each one is due at a fixed time and its latency counts from then, so a database that falls behind
   shows its queue instead of hiding it. Reads or write batches still waiting 30 s after the end are dropped and
   counted, as are failed reads.
6. **R1, retention.** Delete everything older than 2 years while Q1 is probed 10 times/s. P1 and MongoDB: one
   delete. T1/T2: `drop_chunks` for the whole chunks, then a delete for the chunk that straddles the cutoff.

Latency is what the client sees, from sending the query to receiving every row, with as little decoding as the
drivers allow (raw BSON for MongoDB, `jsonb` left as text for Postgres). The summary goes to
`results/bench/<variant>-<dataset>.json`: p50/p95/p99 and rows returned per query, the database container's CPU
and disk use, CPU throttling, and each phase's time window for the Grafana dashboards. Every timed operation is in
`results/bench/raw/`. W1, W2 and R1 change the data, so reload a variant before benchmarking it again.

## Implementation plan

```
001-activity-logs-mongo-vs-timescale/
  lab.sh                    lifecycle commands                        ✅
  docker-compose.yml        engines with limits, one profile each     ✅
  generator/generate.py     seeded dataset generator                  ✅
  mongo/setup.js, indexes.js            M1 / M2 / M3                  ✅
  postgres/schema.sql, indexes.sql      P1 (indexes shared by T1/T2)  ✅
  postgres/compare-indexes.sh  B-tree vs BRIN on P1                   ✅
  timescale/schema.sql      T1 (+ chunk size option)                  ✅
  timescale/t2-compression.sql                                        ✅
  loaders/                  convert once, then timed bulk load        ✅
  bench/                    times Q1–Q8 (cold, warm), W1, W2, R1 against the DB             ✅
  results/                  load/*.json, indexes/*.json, then benchmark CSVs per variant/size
  img/                      charts
```

Phase 2 (optional): put a small HTTP "history service" in front of each engine and drive it with k6,
so the numbers are end-to-end the way an app would see them.

## Results

So far: the **S dataset** (10 M events over 3 years), with the database at lab size `medium` (2 vCPU, 4 GB). The cost
model and the M / L datasets are still to come. Raw numbers, image digests and every timed operation are in
[`results/load/`](results/load), [`results/indexes/`](results/indexes) and [`results/bench/`](results/bench).

**All six variants return the same answers:** every query × parameter set (188 pairs) gave identical rows.

### Loading 10 M events

Medians of 3 runs. "Ready" = bulk load + indexes + `VACUUM ANALYZE` (+ compression and the daily aggregate for T2).

| Variant | Ready in | Bulk load | Database CPU used | On disk |
| --- | --- | --- | --- | --- |
| M1 (no indexes) | 51 s | 201k events/s | 66 CPU-s | 1.25 GB |
| P1 | 116 s | 389k events/s | 171 CPU-s | 3.49 GB |
| M2 | 126 s | 202k events/s | 152 CPU-s | 2.12 GB |
| T1 | 151 s | 235k events/s | 166 CPU-s | 3.53 GB |
| T2 | 220 s | 234k events/s | 235 CPU-s | **1.21 GB** |
| M3 | 356 s | 32k events/s | 517 CPU-s | 1.94 GB |

### Reads

Milliseconds, **median (p95)**, as the client sees them with every row fetched. Warm: 30 runs after a warm-up.

| Warm | P1 | T1 | T2 | M1 | M2 | M3 |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 item history, page 1 | 0.09 (0.21) | 31.6 (35.5) | 10.2 (14.8) | 4,192 (4,343) | 0.28 (0.36) | 1,623 (3,924) |
| Q1 page 200 (`OFFSET`) | 2.39 (2.65) | 26.3 (36.7) | 110 (144) | 4,304 (4,478) | 2.48 (91.4) | 463 (964) |
| Q1 page 200 (keyset) | 0.22 (0.30) | 3.23 (14.5) | 6.06 (40.7) | 4,258 (4,549) | 0.34 (1.15) | 92.3 (375) |
| Q2 SKU history | 0.06 (0.12) | 29.5 (47.5) | 8.43 (14.1) | 4,339 (4,601) | 0.33 (0.96) | 675 (4,219) |
| Q3 one staff member, 30 days | 0.29 (1.00) | 0.95 (1.66) | 2.24 (6.60) | 4,620 (4,810) | 1.68 (10.1) | 17.8 (67.9) |
| Q4 by reference | 0.09 (0.17) | 4.54 (15.1) | 12.2 (45.1) | 4,761 (5,035) | 0.20 (0.29) | 228 (3,538) |
| Q5 store export, 100 rows | 0.35 (0.43) | 0.76 (1.06) | 1.58 (1.74) | 4,163 (4,304) | 0.70 (1.90) | 1.88 (8.11) |
| Q6 `reserve` events, 3 days | 18.8 (19.8) | 21.1 (29.3) | 18.6 (21.4) | 4,547 (4,724) | 18.0 (28.5) | 112 (157) |
| Q7 daily chart, 12 months | 27.7 (313) | 29.3 (294) | 2.94 (3.66) | 4,361 (4,669) | 97.7 (1,209) | 227 (835) |
| Q8 one whole day (62k rows) | 600 (770) | 224 (251) | 208 (233) | 5,026 (5,158) | 5,151 (5,355) | 209 (263) |

Cold: 10 runs, each right after a database restart with the OS page cache dropped.

| Cold | P1 | T1 | T2 | M1 | M2 | M3 |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 item history, page 1 | 16.2 (18.0) | 487 (517) | 817 (1,147) | 7,604 (7,696) | 23.3 (42.5) | 5,653 (10,034) |
| Q1 page 200 (`OFFSET`) | 436 (453) | 770 (882) | 939 (1,183) | 7,671 (7,729) | 1,728 (2,324) | 2,229 (3,392) |
| Q1 page 200 (keyset) | 17.7 (18.8) | 164 (277) | 228 (386) | 7,634 (7,695) | 28.6 (38.0) | 758 (1,765) |
| Q2 SKU history | 14.3 (17.2) | 487 (511) | 790 (1,025) | 7,661 (7,780) | 17.4 (50.5) | 1,482 (7,476) |
| Q3 one staff member, 30 days | 22.7 (43.7) | 51.3 (71.1) | 73.4 (94.6) | 7,890 (7,932) | 102 (210) | 109 (438) |
| Q4 by reference | 11.2 (30.2) | 401 (423) | 629 (698) | 7,998 (8,144) | 20.2 (25.3) | 3,750 (9,918) |
| Q5 store export, 100 rows | 23.4 (25.4) | 35.8 (46.4) | 46.6 (55.8) | 7,610 (7,821) | 62.4 (103) | 63.7 (86.1) |
| Q6 `reserve` events, 3 days | 95.2 (109) | 64.4 (69.0) | 63.6 (70.5) | 7,857 (7,925) | 194 (202) | 210 (249) |
| Q7 daily chart, 12 months | 1,279 (4,517) | 357 (1,229) | 196 (248) | 7,743 (8,222) | 3,795 (7,042) | 1,586 (4,324) |
| Q8 one whole day (62k rows) | 1,356 (1,371) | 268 (288) | 255 (272) | 8,416 (8,453) | 8,111 (8,216) | 265 (298) |

### Writes and retention

| | W1: ingest, flat out | W2: writes kept up (target 5,000/s) | W2: reads p50 / p95 / p99 | R1: delete 1.9 M old events | R1: Q1 meanwhile, p50 / p99 |
| --- | --- | --- | --- | --- | --- |
| P1 | 27k events/s | 5,030/s | 0.90 / 3.64 / 6.10 ms | 1.9 s | 1.2 / 5.5 ms |
| T1 | 33k events/s | 5,031/s | 17 / 47 / 60 ms | **0.2 s** | 43 / 87 ms |
| T2 | 31k events/s | 5,031/s | 17 / 81 / 103 ms | 14 s | 3.0 / 7.5 s, **46 of 158 failed** (deadlocks) |
| M1 | **238k events/s** | 5,025/s | 1,185 of 1,201 reads never ran (dropped) | 255 s | dropped 2,535 of 2,567 |
| M2 | 9k events/s | 4,995/s | 7.1 / 21 / 64 ms | 598 s | 2.4 / 7.5 ms |
| M3 | 15k events/s | **793/s** (453 batches dropped) | 1,132 of 1,201 reads dropped | 715 s | dropped 6,977 of 7,167 |

"Dropped" = still waiting 30 s after the phase ended (see [How the benchmark works](#how-the-benchmark-works)).

### B-tree vs BRIN on `created_at` (P1, Q8: one day = 62k rows)

| Row order | Correlation | No index | B-tree (214 MB, built in 5.0 s) | BRIN (72 KB, built in 1.6 s) |
| --- | --- | --- | --- | --- |
| `jobs2` (2 load streams) | 0.9964 | 452 ms, 187,584 pages | 7.0 ms, 1,375 pages | 13.2 ms, 1,802 pages |
| `jobs1` (time order) | 1.0000 | 453 ms, 187,648 pages | 7.2 ms, 1,348 pages | 13.3 ms, 1,674 pages |
| `clustered` | 1.0000 | 475 ms, 187,623 pages | 6.9 ms, 1,339 pages | 11.5 ms, 1,290 pages |

One warm run each; pages touched from `EXPLAIN (ANALYZE, BUFFERS)`. "No index" is a full table scan.

## Surprises

- **The first MongoDB load measured the wrong program.** `mongoimport` parses every JSON document on the client:
  it used ~3 CPU cores while `mongod` sat at ~0.5. Loading BSON with `mongorestore` instead made M1/M2 about
  5× faster (253 s → 50 s).
- **Insert order matters a lot for time-series collections.** `mongorestore` inserts unordered by default, and M3
  then kept reopening buckets: 4–6× the database CPU for the same data. In file order, M3 loaded in 314 s
  instead of ~1,650 s.
- **No date filter = every chunk.** "Newest 25 events for this item" has no time range, so Timescale walks all
  157 weekly chunks: ~30 ms warm and ~0.5 s cold on T1, against 0.09 ms and 16 ms on plain Postgres with the same index.
- **`drop_chunks` can deadlock with readers.** On T2, 46 of 158 Q1 probes failed with "deadlock detected" while old
  chunks were dropped (T1: none at this size). Dropping chunks takes exclusive locks while readers hold shared ones.
- **Deleting is cheap in Postgres, for now.** P1 deleted 1.9 M rows in 1.9 s because `DELETE` only marks rows dead;
  `VACUUM` pays later. MongoDB really removes the documents and their index entries: 10 min on M2.
- **MongoDB's own time-series collection is a poor fit here.** Its buckets are grouped by store, so "one item's
  history" can't use an index well: Q1 takes 1.6 s warm, and under W2 it fell to 793 writes/s and dropped
  almost every read.
- **The continuous aggregate is the biggest single win:** the 12-month chart (Q7) takes 2.9 ms on T2 against
  ~28 ms on P1/T1, and stays under 250 ms cold.
- **BRIN is ~3,000× smaller than the B-tree and only ~2× slower** for a whole day. Row order barely mattered,
  because even 2 parallel load streams leave the table almost in time order (correlation 0.996).

## Conclusion

_After the cost model._
