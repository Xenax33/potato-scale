-- P1: plain PostgreSQL. The control that separates "Postgres" from "Timescale".
-- Usage: docker compose exec postgres psql -U postgres -d potato -f /setup/schema.sql

DROP TABLE IF EXISTS activity_logs;

CREATE TABLE activity_logs (
  time        timestamptz NOT NULL,
  service     text        NOT NULL,
  action      text        NOT NULL,
  actor_id    bigint,
  entity_type text        NOT NULL,
  entity_id   bigint      NOT NULL,
  metadata    jsonb
);

-- Create indexes AFTER bulk loading (COPY), not before. That's much faster, and the time taken is part of the result.
-- CREATE INDEX ON activity_logs (entity_type, entity_id, time DESC);        -- Q1
-- CREATE INDEX ON activity_logs (actor_id, time DESC);                      -- Q2
-- CREATE INDEX ON activity_logs (service, time DESC);                       -- Q3
-- CREATE INDEX ON activity_logs (time DESC);                                -- Q4, R1
-- CREATE INDEX ON activity_logs (((metadata->>'order_id')::bigint));        -- Q5
-- ANALYZE activity_logs;
