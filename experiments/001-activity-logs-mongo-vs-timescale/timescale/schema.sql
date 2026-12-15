-- T1: TimescaleDB hypertable, a straight migration with the same indexes as P1.
-- Usage: docker compose exec timescale psql -U postgres -d potato -f /setup/schema.sql

CREATE EXTENSION IF NOT EXISTS timescaledb;
DROP TABLE IF EXISTS activity_logs CASCADE;

CREATE TABLE activity_logs (
  time        timestamptz NOT NULL,
  service     text        NOT NULL,
  action      text        NOT NULL,
  actor_id    bigint,
  entity_type text        NOT NULL,
  entity_id   bigint      NOT NULL,
  metadata    jsonb
);

-- 1-day chunks. Also creates an index on (time DESC) automatically.
SELECT create_hypertable('activity_logs', by_range('time', INTERVAL '1 day'));

-- Create AFTER bulk loading, same as P1:
-- CREATE INDEX ON activity_logs (entity_type, entity_id, time DESC);        -- Q1
-- CREATE INDEX ON activity_logs (actor_id, time DESC);                      -- Q2
-- CREATE INDEX ON activity_logs (service, time DESC);                       -- Q3
-- CREATE INDEX ON activity_logs (((metadata->>'order_id')::bigint));        -- Q5
-- ANALYZE activity_logs;

-- Retention (R1) is then just:
-- SELECT drop_chunks('activity_logs', older_than => INTERVAL '90 days');
