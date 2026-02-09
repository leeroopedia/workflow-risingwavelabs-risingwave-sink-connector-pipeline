-- Example: Kafka Sink
-- Publishes transformed streaming data to a Kafka topic.
--
-- Prerequisites:
--   - Kafka/Redpanda broker running
--   - RisingWave running with create_source.sql already executed

CREATE SINK bhv_kafka_sink
FROM bhv_mv WITH (
    connector = 'kafka',
    'properties.bootstrap.server' = 'message_queue:29092',
    topic = 'user_behaviors_output',
    primary_key = 'user_id'
) FORMAT PLAIN ENCODE JSON;
