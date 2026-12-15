-- P1: plain PostgreSQL. The control that separates "Postgres" from "Timescale".
-- Usage: docker compose exec postgres psql -U postgres -d potato -f /setup/schema.sql
--
-- One row per inventory event in a multi-store retail system: stock moved, or a price changed.

DROP TABLE IF EXISTS inventory_events;

-- No primary key: events are append-only and never updated.
CREATE TABLE inventory_events (
  created_at        timestamptz NOT NULL,
  store_id          integer     NOT NULL,
  item_id           bigint      NOT NULL,
  sku_id            bigint,                -- NULL for item-level changes
  actor_id          bigint,                -- staff member; NULL for automated changes
  channel           text        NOT NULL,  -- web | pos | marketplace | api | import | system
  reason            text        NOT NULL,  -- sale | return | restock | adjustment | transfer | price_change | reserve | release | count
  ref_type          text,                  -- order | purchase_order | batch | transfer | count_session
  ref_id            bigint,
  stock_delta       integer     NOT NULL,
  stock_after       integer     NOT NULL,
  price_cents       integer     NOT NULL,
  price_delta_cents integer     NOT NULL,
  cost_cents        integer     NOT NULL,
  cost_delta_cents  integer     NOT NULL,
  attributes        jsonb,                 -- e.g. {"size": "M", "color": "navy"}
  event_id          uuid        NOT NULL
);

-- Create indexes AFTER bulk loading (COPY), not before. That's much faster, and the time taken is part of the result.
-- CREATE INDEX ON inventory_events (store_id, item_id, created_at DESC);   -- Q1 item history
-- CREATE INDEX ON inventory_events (store_id, sku_id, created_at DESC);    -- Q2 SKU history
-- CREATE INDEX ON inventory_events (store_id, actor_id, created_at DESC);  -- Q3 staff activity
-- CREATE INDEX ON inventory_events (store_id, ref_type, ref_id);           -- Q4 reference lookup
-- CREATE INDEX ON inventory_events (store_id, created_at DESC);            -- Q5 export, Q7
-- CREATE INDEX ON inventory_events (reason, created_at DESC);              -- Q6 ops report
-- ANALYZE inventory_events;
