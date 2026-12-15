-- T1: TimescaleDB hypertable, a straight migration: same columns as P1, same indexes (postgres/indexes.sql).
-- Chunk size is 7 days unless the caller sets chunk_days (the "1-day vs 7-day chunks" comparison):
--   psql -v chunk_days=1 ... < timescale/schema.sql

\if :{?chunk_days}
\else
  \set chunk_days 7
\endif

CREATE EXTENSION IF NOT EXISTS timescaledb;
DROP TABLE IF EXISTS inventory_events CASCADE;

CREATE TABLE inventory_events (
  created_at        timestamptz NOT NULL,
  store_id          integer     NOT NULL,
  item_id           integer     NOT NULL,
  sku_id            integer,
  actor_id          integer,
  channel           text        NOT NULL,
  reason            text        NOT NULL,
  ref_type          text,
  ref_id            integer,
  stock_delta       integer     NOT NULL,
  stock_after       integer     NOT NULL,
  price_cents       integer     NOT NULL,
  price_delta_cents integer     NOT NULL,
  cost_cents        integer     NOT NULL,
  cost_delta_cents  integer     NOT NULL,
  attributes        jsonb,
  event_id          uuid        NOT NULL
);

-- Timescale's rule of thumb: recent chunks should fit in ~25% of RAM (1 GB of the 4 GB).
-- A week of the L dataset is ~0.4 GB, so 7-day chunks fit; 1-day chunks over 3+ years
-- mean 1,000+ chunks, which is what the chunk comparison measures.
-- No default created_at index: T1 gets exactly the same indexes as P1.
SELECT create_hypertable('inventory_events',
  by_range('created_at', make_interval(days => :chunk_days)),
  create_default_indexes => false);

-- Retention (R1) is then just:
-- SELECT drop_chunks('inventory_events', older_than => INTERVAL '2 years');
