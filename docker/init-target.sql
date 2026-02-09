-- Initialize the PostgreSQL target database with tables
-- that match the materialized view schemas from RisingWave.

CREATE TABLE IF NOT EXISTS bhv_target (
    user_id     INTEGER PRIMARY KEY,
    target_id   VARCHAR,
    event_timestamp TIMESTAMP
);

CREATE TABLE IF NOT EXISTS user_event_counts_target (
    user_id     INTEGER PRIMARY KEY,
    event_count BIGINT
);
