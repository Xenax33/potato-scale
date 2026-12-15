-- P1: plain PostgreSQL. The control that separates "Postgres" from "Timescale".
-- One row per inventory event in a multi-store retail system: stock moved, or a price changed.
-- Indexes are created after the bulk load, by indexes.sql (shared with T1/T2).

DROP TABLE IF EXISTS inventory_events;

-- No primary key: events are append-only and never updated.
-- IDs are 4-byte integers: they all fit, and MongoDB stores numbers that fit as 32-bit too.
CREATE TABLE inventory_events (
  created_at        timestamptz NOT NULL,
  store_id          integer     NOT NULL,
  item_id           integer     NOT NULL,
  sku_id            integer,               -- NULL for item-level changes
  actor_id          integer,               -- staff member; NULL for automated changes
  channel           text        NOT NULL,  -- web | pos | marketplace | api | import | system
  reason            text        NOT NULL,  -- sale | return | restock | adjustment | transfer | price_change | reserve | release | count
  ref_type          text,                  -- order | purchase_order | batch | transfer | count_session
  ref_id            integer,
  stock_delta       integer     NOT NULL,
  stock_after       integer     NOT NULL,
  price_cents       integer     NOT NULL,
  price_delta_cents integer     NOT NULL,
  cost_cents        integer     NOT NULL,
  cost_delta_cents  integer     NOT NULL,
  attributes        jsonb,                 -- e.g. {"size": "M", "color": "navy"}
  event_id          uuid        NOT NULL
);
