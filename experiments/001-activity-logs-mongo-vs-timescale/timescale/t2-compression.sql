-- T2 = T1 + compression + continuous aggregate. Run after schema.sql, the load and the indexes.
--
-- Design choice to examine in the results: segmentby = service makes Q3/Q4 fast on
-- compressed chunks, but Q1 (lookup by entity_id) has to decompress segments to find rows.
-- Try segmentby = 'entity_type' too if Q1 suffers.
-- (Newer Timescale versions call this "columnstore"; the compression API below still works.)

ALTER TABLE activity_logs SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = 'service',
  timescaledb.compress_orderby   = 'time DESC'
);

-- Compress the history immediately for the benchmark (a policy would do it in the background):
SELECT compress_chunk(c, if_not_compressed => true)
FROM show_chunks('activity_logs', older_than => INTERVAL '7 days') AS c;

SELECT add_compression_policy('activity_logs', INTERVAL '7 days');

-- Q3/Q4 read from this instead of the raw table
CREATE MATERIALIZED VIEW activity_hourly
WITH (timescaledb.continuous) AS
SELECT time_bucket(INTERVAL '1 hour', time) AS bucket,
       service,
       action,
       count(*) AS events
FROM activity_logs
GROUP BY bucket, service, action
WITH DATA;

SELECT add_continuous_aggregate_policy('activity_hourly',
  start_offset      => INTERVAL '3 days',
  end_offset        => INTERVAL '1 hour',
  schedule_interval => INTERVAL '30 minutes');

-- Storage, before vs after compression:
SELECT pg_size_pretty(before_compression_total_bytes) AS before,
       pg_size_pretty(after_compression_total_bytes)  AS after
FROM hypertable_compression_stats('activity_logs');
