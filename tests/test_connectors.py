"""Tests for sink connector configuration and SQL generation."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.connectors.base import SinkConnectorConfig, SinkType
from src.connectors.registry import get_connector_config, SINK_CONNECTORS


def test_sink_connector_config_build_with_clause():
    """Test that the WITH clause is generated correctly."""
    config = SinkConnectorConfig(
        connector="jdbc",
        sink_type=SinkType.UPSERT,
        primary_key="id",
        properties={"jdbc.url": "jdbc:postgresql://localhost:5432/db", "user": "test"},
    )
    clause = config.build_with_clause()
    assert "connector = 'jdbc'" in clause
    assert "'jdbc.url' = 'jdbc:postgresql://localhost:5432/db'" in clause
    assert "user = 'test'" in clause
    assert "type = 'upsert'" in clause
    assert "primary_key = 'id'" in clause


def test_sink_connector_config_build_create_sink_sql():
    """Test full CREATE SINK SQL generation."""
    config = SinkConnectorConfig(
        connector="elasticsearch",
        sink_type=SinkType.UPSERT,
        primary_key="user_id",
        properties={"url": "http://es:9200", "index": "test"},
    )
    sql = config.build_create_sink_sql("my_sink", "my_mv")
    assert sql.startswith("CREATE SINK my_sink")
    assert "FROM my_mv" in sql
    assert "connector = 'elasticsearch'" in sql
    assert "index = 'test'" in sql
    assert sql.endswith(";")


def test_registry_all_connectors_exist():
    """All expected connectors are registered."""
    expected = {"postgres", "mysql", "elasticsearch", "redis", "clickhouse", "kafka"}
    assert expected == set(SINK_CONNECTORS.keys())


def test_get_connector_config_postgres():
    """get_connector_config returns a valid PostgreSQL config."""
    config = get_connector_config("postgres", table_name="orders")
    assert config.connector == "jdbc"
    assert config.properties["table.name"] == "orders"
    assert config.sink_type == SinkType.UPSERT


def test_get_connector_config_elasticsearch():
    """get_connector_config returns a valid Elasticsearch config."""
    config = get_connector_config("elasticsearch", index="events")
    assert config.connector == "elasticsearch"
    assert config.properties["index"] == "events"


def test_get_connector_config_redis():
    """get_connector_config returns a valid Redis config."""
    config = get_connector_config("redis")
    assert config.connector == "redis"
    assert config.sink_type == SinkType.APPEND_ONLY
    assert config.format_clause is not None


def test_get_connector_config_clickhouse():
    """get_connector_config returns a valid ClickHouse config."""
    config = get_connector_config("clickhouse", table_name="metrics")
    assert config.connector == "clickhouse"
    assert config.properties["clickhouse.table"] == "metrics"
    assert config.force_append_only is True


def test_get_connector_config_kafka():
    """get_connector_config returns a valid Kafka config."""
    config = get_connector_config("kafka", topic="output")
    assert config.connector == "kafka"
    assert config.properties["topic"] == "output"


def test_get_connector_config_unknown_raises():
    """get_connector_config raises ValueError for unknown connectors."""
    try:
        get_connector_config("nonexistent")
        assert False, "Should have raised ValueError"
    except ValueError as e:
        assert "nonexistent" in str(e)
        assert "Supported connectors" in str(e)


def test_format_clause_in_sql():
    """Format clauses are appended to the CREATE SINK SQL."""
    config = SinkConnectorConfig(
        connector="kafka",
        sink_type=SinkType.APPEND_ONLY,
        properties={"topic": "out"},
        format_clause="FORMAT PLAIN ENCODE JSON",
    )
    sql = config.build_create_sink_sql("kafka_sink", "my_mv")
    assert "FORMAT PLAIN ENCODE JSON" in sql


if __name__ == "__main__":
    # Simple test runner
    test_functions = [v for k, v in globals().items() if k.startswith("test_")]
    passed = 0
    failed = 0
    for test_fn in test_functions:
        try:
            test_fn()
            print(f"  PASS: {test_fn.__name__}")
            passed += 1
        except Exception as e:
            print(f"  FAIL: {test_fn.__name__}: {e}")
            failed += 1
    print(f"\n{passed} passed, {failed} failed out of {passed + failed} tests")
    sys.exit(1 if failed else 0)
