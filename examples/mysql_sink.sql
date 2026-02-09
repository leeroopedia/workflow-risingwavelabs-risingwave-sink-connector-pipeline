-- Example: MySQL Sink (via JDBC)
-- Delivers streaming data to a MySQL database.
--
-- Prerequisites:
--   - MySQL 8.x running on port 3306
--   - Target table created:
--     CREATE TABLE mydb.bhv_target (
--       user_id INT PRIMARY KEY,
--       target_id VARCHAR(255),
--       event_timestamp DATETIME
--     );
--   - RisingWave running with create_source.sql already executed

CREATE SINK bhv_mysql_sink
FROM bhv_mv WITH (
    connector = 'jdbc',
    jdbc.url = 'jdbc:mysql://mysql:3306/mydb',
    user = 'root',
    password = '123456',
    table.name = 'bhv_target',
    type = 'upsert',
    primary_key = 'user_id'
);
