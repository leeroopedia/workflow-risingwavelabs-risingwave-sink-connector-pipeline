-- Example: Elasticsearch Sink
-- Delivers transformed streaming data to an Elasticsearch index.
--
-- Prerequisites:
--   - Elasticsearch 7.x or 8.x running on port 9200
--   - RisingWave running with create_source.sql already executed

SET sink_decouple = false;

CREATE SINK bhv_es_sink
FROM bhv_mv WITH (
    connector = 'elasticsearch',
    type = 'upsert',
    index = 'user_behaviors',
    url = 'http://elasticsearch:9200',
    username = 'elastic',
    password = 'risingwave',
    primary_key = 'user_id'
);
