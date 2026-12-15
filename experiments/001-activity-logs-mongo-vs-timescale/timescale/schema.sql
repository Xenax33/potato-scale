-- T1: TimescaleDB hypertable, a straight migration with the same columns and indexes as P1.
-- Usage: docker compose exec timescale psql -U postgres -d potato -f /setup/schema.sql
-- Chunk size: 7 days by default; the "1-day vs 7-day chunks" comparison passes chunk_days=1:
--   psql ... -v chunk_days=1 -f /setup/schema.sql

\if :{?chunk_days}
\else
  \set chunk_days 7
\endif

CREATE EXTENSION IF NOT EXISTS timescaledb;
DROP TABLE IF EXISTS inventory_events CASCADE;

CREATE TABLE inventory_events (
  created_at        timestamptz NOT NULL,
  store_id          integer     NOT NULL,
  item_id           bigint      NOT NULL,
  sku_id            bigint,
  actor_id          bigint,
  channel           text        NOT NULL,
  reason            text        NOT NULL,
  ref_type          text,
  ref_id            bigint,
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
SELECT create_hypertable('inventory_events',
  by_range('created_at', make_interval(days => :chunk_days)));

-- Create AFTER bulk loading, same as P1 (the (created_at DESC) index already exists):
-- CREATE INDEX ON inventory_events (store_id, item_id, created_at DESC);   -- Q1
-- CREATE INDEX ON inventory_events (store_id, sku_id, created_at DESC);    -- Q2
-- CREATE INDEX ON inventory_events (store_id, actor_id, created_at DESC);  -- Q3
-- CREATE INDEX ON inventory_events (store_id, ref_type, ref_id);           -- Q4
-- CREATE INDEX ON inventory_events (store_id, created_at DESC);            -- Q5, Q7
-- CREATE INDEX ON inventory_events (reason, created_at DESC);              -- Q6
-- ANALYZE inventory_events;

-- Retention (R1) is then just:
-- SELECT drop_chunks('inventory_events', older_than => INTERVAL '2 years');
