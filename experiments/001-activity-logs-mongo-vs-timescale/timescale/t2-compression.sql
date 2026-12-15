-- T2 = T1 + compression + continuous aggregate. Run after schema.sql, the load and the indexes.
--
-- segmentby = store_id: almost every query filters by one store, so each store's rows are
-- compressed together and a query only decompresses its own store's segments.
-- (Newer Timescale versions call this "columnstore"; the compression API below still works.)

ALTER TABLE inventory_events SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = 'store_id',
  timescaledb.compress_orderby   = 'created_at DESC'
);

-- Compress everything except the newest 14 days of the data (the chunks that would still receive inserts).
-- Measured from the dataset's last event rather than now(), so the result doesn't depend on the run date.
SELECT count(compress_chunk(c, if_not_compressed => true)) AS chunks_compressed
FROM show_chunks('inventory_events',
       older_than => (SELECT max(created_at) FROM inventory_events) - INTERVAL '14 days') AS c;

-- Q7 (daily units sold / restocked per store) reads from this instead of the raw table
CREATE MATERIALIZED VIEW inventory_daily
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 day', created_at) AS day,
       store_id,
       reason,
       count(*)         AS events,
       sum(stock_delta) AS units
FROM inventory_events
GROUP BY day, store_id, reason
WITH DATA;

-- In production you'd also add background policies. They're left out here so no background jobs run
-- during the benchmark:
--   SELECT add_compression_policy('inventory_events', INTERVAL '14 days');
--   SELECT add_continuous_aggregate_policy('inventory_daily', start_offset => INTERVAL '3 days',
--     end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '30 minutes');

-- Storage, before vs after compression:
SELECT pg_size_pretty(before_compression_total_bytes) AS before,
       pg_size_pretty(after_compression_total_bytes)  AS after
FROM hypertable_compression_stats('inventory_events');
