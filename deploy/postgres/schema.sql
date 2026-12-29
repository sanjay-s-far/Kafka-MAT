-- Kafka MAT tables for Flexi mode. See docs/database.md.
-- The server runs this file at startup when a table is missing. A DBA can also run it by hand:
--   psql -h HOST -U USER -d kafka_mat -f deploy/postgres/schema.sql

-- 1. Metric history, one row per metric per collection.
CREATE TABLE IF NOT EXISTS kmat_metrics (
    cluster TEXT             NOT NULL,
    metric  TEXT             NOT NULL,
    ts      BIGINT           NOT NULL,
    value   DOUBLE PRECISION NOT NULL
);
CREATE INDEX IF NOT EXISTS kmat_metrics_series_idx ON kmat_metrics (cluster, metric, ts);
CREATE INDEX IF NOT EXISTS kmat_metrics_ts_idx ON kmat_metrics (ts);

-- 2. Alerts: the rules (kind 'rule') and their firing history (kind 'event').
CREATE TABLE IF NOT EXISTS kmat_alerts (
    id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind    TEXT   NOT NULL CHECK (kind IN ('rule', 'event')),
    rule_id TEXT   NOT NULL,
    cluster TEXT   NOT NULL,
    name    TEXT   NOT NULL,
    ts      BIGINT NOT NULL,
    body    JSONB  NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS kmat_alerts_rule_idx ON kmat_alerts (rule_id) WHERE kind = 'rule';

-- 3. Dashboards, one row each.
CREATE TABLE IF NOT EXISTS kmat_dashboards (
    id       TEXT    PRIMARY KEY,
    cluster  TEXT    NOT NULL,
    name     TEXT    NOT NULL,
    position INTEGER NOT NULL,
    body     JSONB   NOT NULL
);
