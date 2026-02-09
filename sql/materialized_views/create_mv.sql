-- Materialized view that transforms the raw event stream.
-- This simple projection selects a subset of columns.
-- In practice, add aggregations, joins, filters, or window functions.

CREATE MATERIALIZED VIEW IF NOT EXISTS bhv_mv AS
SELECT
    user_id,
    target_id,
    event_timestamp
FROM
    user_behaviors;

-- Example: aggregated view counting events per user
CREATE MATERIALIZED VIEW IF NOT EXISTS user_event_counts AS
SELECT
    user_id,
    COUNT(*) AS event_count
FROM
    user_behaviors
GROUP BY
    user_id;
