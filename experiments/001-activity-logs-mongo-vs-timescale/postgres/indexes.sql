-- Indexes for P1, T1 and T2, created AFTER the bulk load (much faster than maintaining them during it).
-- The same logical indexes exist in mongo/indexes.js.

CREATE INDEX ON inventory_events (store_id, item_id, created_at DESC);   -- Q1 item history
CREATE INDEX ON inventory_events (store_id, sku_id, created_at DESC);    -- Q2 SKU history
CREATE INDEX ON inventory_events (store_id, actor_id, created_at DESC);  -- Q3 staff activity
CREATE INDEX ON inventory_events (store_id, ref_type, ref_id);           -- Q4 reference lookup
CREATE INDEX ON inventory_events (store_id, created_at DESC);            -- Q5 export, Q7
CREATE INDEX ON inventory_events (reason, created_at DESC);              -- Q6 ops report
