-- Example: ClickHouse Sink
-- Delivers streaming data to ClickHouse for OLAP analytics.
--
-- Prerequisites:
--   - ClickHouse server running on port 8123
--   - Target table created in ClickHouse:
--     CREATE TABLE default.bhv_target (
--       user_id Int32,
--       target_id String,
--       event_timestamp DateTime
--     ) ENGINE = MergeTree() ORDER BY user_id;
--   - RisingWave running with create_source.sql already executed

SET sink_decouple = false;

CREATE SINK bhv_clickhouse_sink
FROM bhv_mv WITH (
    connector = 'clickhouse',
    type = 'append-only',
    force_append_only = 'true',
    clickhouse.url = 'http://clickhouse-server:8123',
    clickhouse.user = 'default',
    clickhouse.password = 'default',
    clickhouse.database = 'default',
    clickhouse.table = 'bhv_target'
);
