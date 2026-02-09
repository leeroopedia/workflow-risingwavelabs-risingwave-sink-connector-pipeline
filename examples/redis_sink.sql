-- Example: Redis Sink
-- Writes streaming data to Redis with JSON or template encoding.
--
-- Prerequisites:
--   - Redis running on port 6379
--   - RisingWave running with create_source.sql already executed

-- Option 1: JSON encoding (stores full JSON objects)
CREATE SINK bhv_redis_json_sink
FROM bhv_mv WITH (
    connector = 'redis',
    redis.url = 'redis://redis:6379/',
    primary_key = 'user_id'
) FORMAT PLAIN ENCODE JSON(force_append_only='true');

-- Option 2: Template encoding (custom key-value format)
CREATE SINK bhv_redis_template_sink
FROM bhv_mv WITH (
    connector = 'redis',
    redis.url = 'redis://redis:6379/',
    primary_key = 'user_id'
) FORMAT PLAIN ENCODE TEMPLATE(
    force_append_only = 'true',
    key_format = 'UserID:{user_id}',
    value_format = 'TargetID:{target_id},Timestamp:{event_timestamp}'
);
