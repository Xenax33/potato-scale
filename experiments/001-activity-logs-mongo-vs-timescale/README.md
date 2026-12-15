# 001: Activity logs: MongoDB vs TimescaleDB

> Fill in last.

## Background

This is based on a real migration I worked on. An e-commerce platform was moving from a monolith to
microservices, and every service wrote activity logs into one shared MongoDB collection. It grew to
roughly 300 GB and queries got slow, so the logs were migrated to TimescaleDB. I helped with
the migration but left before seeing whether it paid off: faster queries? lower cloud bill?

This experiment rebuilds that scenario with **synthetic data** to find out.
No proprietary code, schema, data or numbers from that company are used.

## Questions

1. **Query latency**: how fast are typical log reads on each engine?
2. **Ingest**: how many events/sec can each one take while staying responsive?
3. **Storage**: how many GB does the same dataset take? (This is most of the cloud cost.)
4. **Retention**: what does deleting 90+ days of old logs cost?
5. **The uncomfortable one: was it the database, or the data model?** Would a well-indexed
   MongoDB (or a MongoDB time-series collection) have fixed it without a migration?

## Hypothesis

_Edit before running, then freeze._

- H1: TimescaleDB with compression uses **5×+ less disk** than a regular MongoDB collection.
- H2: For single-entity history (Q1), well-indexed MongoDB (M2) is about as fast as TimescaleDB.
  The original slowness was mostly **missing indexes**.
- H3: For time-range aggregations (Q3, Q4), TimescaleDB wins clearly, and continuous aggregates win by orders of magnitude.
- H4: Retention: `drop_chunks` takes milliseconds; `deleteMany` takes minutes and hurts live traffic.
- H5: Plain PostgreSQL (P1) gets most of TimescaleDB's read gains; compression and retention are where Timescale really pulls ahead.

## Resources

| Component | Lab size | vCPU | RAM | ≈ AWS | ≈ Azure | ≈ Google Cloud | ≈ DigitalOcean |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Database under test (one at a time) | `medium` | 2 | 4 GB | t3.medium | B2s | e2-medium | Basic 2 vCPU / 4 GB |
| Benchmark client | separate machine | | | | | | |

Database memory settings follow the usual rules for a 4 GB server: MongoDB WiredTiger cache 2 GB; Postgres/Timescale
`shared_buffers=1GB`, `effective_cache_size=3GB`, `work_mem=32MB`.

The cost-model runs repeat the mixed workload at `xs`, `s1`, `small` and `medium`
(see [instance sizes](../../README.md#instance-sizes)).

## Scaling 300 GB down

300 GB isn't the problem by itself. What hurts is the **working set outgrowing RAM**: indexes and hot data no longer
fit in memory, so queries hit disk. So the test reproduces the ratio of data to RAM rather than the raw size, at three
dataset sizes against the database's 4 GB:

| Size | Events | Approx. raw size | vs 4 GB RAM |
| --- | --- | --- | --- |
| S | 10 M | ~5 GB | about fits |
| M | 50 M | ~25 GB | ~6× RAM |
| L | 150 M | ~75 GB | ~19× RAM, the "300 GB" regime |

The sizes are estimates; record the real ones.

## Synthetic dataset

Generated once with a fixed seed, saved as gzipped NDJSON, and loaded **identically** into every engine.

```json
{
  "time": "2026-06-14T09:31:22.418Z",
  "service": "orders",
  "action": "order.status_changed",
  "actor_id": 48211,
  "entity_type": "order",
  "entity_id": 9918273,
  "metadata": { "from": "paid", "to": "shipped", "order_id": 9918273, "ip": "10.2.3.4" }
}
```

Shape, chosen to look like real-world logs:
- 12 services with **skewed volume** (Zipf: `orders` and `inventory` dominate, `auth` is noisy)
- ~40 actions, 100 k actors, 5 M entities (also Zipf: a few entities are very hot)
- `metadata` 200–800 bytes, with a different shape per action
- 180 days of history with a **day/night cycle** and weekly seasonality

## Variants

| ID | Engine | Setup | What it represents |
| --- | --- | --- | --- |
| M1 | MongoDB 8 | Regular collection, `_id` index only | "It grew organically": the likely original state |
| M2 | MongoDB 8 | Regular collection + compound indexes matching the queries | Fixing Mongo instead of migrating |
| M3 | MongoDB 8 | **Time-series collection** (`metaField: service + entity_type`) | Mongo's own answer to this workload |
| P1 | PostgreSQL 17 | Plain table + the same B-tree indexes | Control: is it Timescale, or just Postgres? |
| T1 | TimescaleDB (PG 17) | Hypertable, 1-day chunks, same indexes | Straight migration |
| T2 | TimescaleDB (PG 17) | T1 + compression on chunks > 7 days + continuous aggregate | Timescale used properly |

Schemas: [`mongo/setup.js`](mongo/setup.js), [`postgres/schema.sql`](postgres/schema.sql),
[`timescale/schema.sql`](timescale/schema.sql), [`timescale/t2-compression.sql`](timescale/t2-compression.sql).

## Workload

| ID | Query / operation | Real-world equivalent |
| --- | --- | --- |
| Q1 | Last 50 events for one entity | Support agent opens an order's history |
| Q2 | All events by one actor in the last 7 days | Audit: "what did this user do?" |
| Q3 | Events per hour per action for one service, last 30 days | Service dashboard |
| Q4 | Daily event count per service, all 180 days | Exec / capacity trend |
| Q5 | Events where `metadata.order_id = N` | Debugging by an ID that lives only in the payload |
| W1 | Sustained inserts: 8 writers, batch size 1 and 500 | Services emitting logs |
| W2 | Mixed: W1 running + Q1–Q3 at a fixed rate | Production: reads while writes keep flowing |
| R1 | Delete everything older than 90 days | Retention job |

Entity, actor and service IDs for each query are sampled from a fixed list (seeded) and shared by all variants,
so hot and cold keys hit every engine the same way.

## Metrics

- Per query: p50 / p95 / p99 over ≥ 30 timed runs, **cold** (database restarted, OS cache dropped) and **warm**
- Ingest: events/sec sustained, and p99 insert latency
- Storage: data + index size on disk, per engine (`dbStats` / `pg_total_relation_size` / `hypertable_size`)
- Resources: CPU, RAM and disk I/O of the database container (cAdvisor)
- R1: wall time, and Q1 p99 measured *during* the delete

## Cost model

For each engine, answer two questions:
1. **Storage cost**: GB on disk × the provider's $/GB-month (gp3 EBS, Atlas, RDS, Timescale Cloud).
2. **Compute cost**: the **smallest lab size** that keeps Q1 p95 < 100 ms and Q3 p95 < 1 s under W2,
   priced as its cloud equivalent from the table above.

Use the prices from the providers' pricing pages on the day you write it up, and cite them. The result is a
**direction** ("about 4× cheaper to store"), not an invoice.

## Fairness rules

- Same container limits, same dataset file, same sampled query parameters
- Logically equivalent indexes wherever the engine supports them (M1 is deliberately the exception)
- One engine running at a time; nothing else running except monitoring
- Image tags pinned, and the **digest** recorded in Results

## Implementation plan

```
001-activity-logs-mongo-vs-timescale/
  docker-compose.yml        engines with limits, one profile each   ✅
  mongo/setup.js            M1 / M2 / M3                            ✅
  postgres/schema.sql       P1                                      ✅
  timescale/schema.sql      T1                                      ✅
  timescale/t2-compression.sql                                      ✅
  generator/                Python, seeded → activity-{S,M,L}.ndjson.gz
  loaders/                  bulk load into each engine (insertMany / COPY)
  bench/                    Python runner: times Q1–Q5 directly against the DB, writes CSV
  results/                  CSV + summary JSON per variant/size
  img/                      charts
```

Phase 2 (optional): put a small FastAPI "logs service" in front of each engine and drive it with k6,
so the numbers are end-to-end HTTP the way the microservices saw them.

## Results

_TBD_

## What I got wrong

## Conclusion
