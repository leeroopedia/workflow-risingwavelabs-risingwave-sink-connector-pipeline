-- Create a streaming source using the built-in datagen connector.
-- This generates synthetic event data for testing without requiring
-- an external message broker.
--
-- For production, replace 'datagen' with 'kafka' and configure:
--   connector = 'kafka',
--   topic = '<your_topic>',
--   properties.bootstrap.server = '<broker:port>',
--   scan.startup.mode = 'earliest'

CREATE SOURCE IF NOT EXISTS user_behaviors (
    user_id     INTEGER,
    target_id   VARCHAR,
    target_type VARCHAR,
    event_timestamp TIMESTAMP,
    behavior_type   VARCHAR,
    parent_target_type VARCHAR,
    parent_target_id   VARCHAR
) WITH (
    connector = 'datagen',
    fields.user_id.kind = 'sequence',
    fields.user_id.start = '1',
    fields.user_id.end = '1000',
    datagen.rows.per.second = '10'
) FORMAT PLAIN ENCODE JSON;
