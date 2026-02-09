-- Default sink configuration: PostgreSQL via JDBC connector.
-- Modify the connector type and parameters for your target system.
--
-- Supported connectors:
--   jdbc (PostgreSQL, MySQL, SQL Server, Snowflake)
--   elasticsearch / opensearch
--   redis
--   clickhouse
--   kafka
--   cassandra / scylladb
--   starrocks / doris
--   dynamodb
--   bigquery
--   http

SET sink_decouple = false;

-- Upsert sink: maintains a synchronized replica in the target database.
-- Updates and deletes in the materialized view propagate to the target.
CREATE SINK bhv_postgres_sink
FROM bhv_mv WITH (
    connector = 'jdbc',
    jdbc.url = 'jdbc:postgresql://postgres:5432/mydb',
    user = 'myuser',
    password = '123456',
    table.name = 'bhv_target',
    type = 'upsert',
    primary_key = 'user_id'
);

-- Append-only sink: writes new events without updates or deletes.
-- Suitable for event logs and immutable audit trails.
CREATE SINK user_counts_postgres_sink
FROM user_event_counts WITH (
    connector = 'jdbc',
    jdbc.url = 'jdbc:postgresql://postgres:5432/mydb',
    user = 'myuser',
    password = '123456',
    table.name = 'user_event_counts_target',
    type = 'upsert',
    primary_key = 'user_id'
);
