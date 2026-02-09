"""
Sink connector registry.

Maps connector type names to their default configuration builders,
mirroring RisingWave's SinkFactory / SinkUtils pattern from the Java
connector-node.
"""

from typing import Dict

from src.connectors.base import SinkConnectorConfig, SinkType


def _postgres_config(
    jdbc_url: str = "jdbc:postgresql://postgres:5432/mydb",
    user: str = "myuser",
    password: str = "123456",
    table_name: str = "target_table",
    primary_key: str = "id",
    sink_type: SinkType = SinkType.UPSERT,
) -> SinkConnectorConfig:
    """Build a PostgreSQL JDBC sink configuration."""
    return SinkConnectorConfig(
        connector="jdbc",
        sink_type=sink_type,
        primary_key=primary_key if sink_type == SinkType.UPSERT else None,
        properties={
            "jdbc.url": jdbc_url,
            "user": user,
            "password": password,
            "table.name": table_name,
        },
    )


def _mysql_config(
    jdbc_url: str = "jdbc:mysql://mysql:3306/mydb",
    user: str = "root",
    password: str = "123456",
    table_name: str = "target_table",
    primary_key: str = "id",
    sink_type: SinkType = SinkType.UPSERT,
) -> SinkConnectorConfig:
    """Build a MySQL JDBC sink configuration."""
    return SinkConnectorConfig(
        connector="jdbc",
        sink_type=sink_type,
        primary_key=primary_key if sink_type == SinkType.UPSERT else None,
        properties={
            "jdbc.url": jdbc_url,
            "user": user,
            "password": password,
            "table.name": table_name,
        },
    )


def _elasticsearch_config(
    url: str = "http://elasticsearch:9200",
    index: str = "test",
    username: str = "elastic",
    password: str = "risingwave",
    primary_key: str = "id",
) -> SinkConnectorConfig:
    """Build an Elasticsearch sink configuration."""
    return SinkConnectorConfig(
        connector="elasticsearch",
        sink_type=SinkType.UPSERT,
        primary_key=primary_key,
        properties={
            "url": url,
            "index": index,
            "username": username,
            "password": password,
        },
    )


def _redis_config(
    url: str = "redis://redis:6379/",
    primary_key: str = "id",
    encode: str = "JSON",
) -> SinkConnectorConfig:
    """Build a Redis sink configuration."""
    format_clause = f"FORMAT PLAIN ENCODE {encode}(force_append_only='true')"
    return SinkConnectorConfig(
        connector="redis",
        sink_type=SinkType.APPEND_ONLY,
        primary_key=primary_key,
        force_append_only=True,
        format_clause=format_clause,
        properties={
            "redis.url": url,
        },
    )


def _clickhouse_config(
    url: str = "http://clickhouse-server:8123",
    user: str = "default",
    password: str = "default",
    database: str = "default",
    table_name: str = "target_table",
) -> SinkConnectorConfig:
    """Build a ClickHouse sink configuration."""
    return SinkConnectorConfig(
        connector="clickhouse",
        sink_type=SinkType.APPEND_ONLY,
        force_append_only=True,
        properties={
            "clickhouse.url": url,
            "clickhouse.user": user,
            "clickhouse.password": password,
            "clickhouse.database": database,
            "clickhouse.table": table_name,
        },
    )


def _kafka_config(
    bootstrap_server: str = "message_queue:29092",
    topic: str = "output_events",
    primary_key: str = "id",
) -> SinkConnectorConfig:
    """Build a Kafka sink configuration."""
    return SinkConnectorConfig(
        connector="kafka",
        sink_type=SinkType.APPEND_ONLY,
        primary_key=primary_key,
        format_clause="FORMAT PLAIN ENCODE JSON",
        properties={
            "properties.bootstrap.server": bootstrap_server,
            "topic": topic,
        },
    )


# Registry of supported sink connectors and their default config builders.
SINK_CONNECTORS: Dict[str, callable] = {
    "postgres": _postgres_config,
    "mysql": _mysql_config,
    "elasticsearch": _elasticsearch_config,
    "redis": _redis_config,
    "clickhouse": _clickhouse_config,
    "kafka": _kafka_config,
}


def get_connector_config(connector_name: str, **kwargs) -> SinkConnectorConfig:
    """Look up a connector by name and return its configuration.

    Args:
        connector_name: One of the registered connector names
            (postgres, mysql, elasticsearch, redis, clickhouse, kafka).
        **kwargs: Override any default parameter for the connector builder.

    Returns:
        A configured SinkConnectorConfig instance.

    Raises:
        ValueError: If the connector name is not registered.
    """
    if connector_name not in SINK_CONNECTORS:
        supported = ", ".join(sorted(SINK_CONNECTORS.keys()))
        raise ValueError(
            f"Unknown connector '{connector_name}'. "
            f"Supported connectors: {supported}"
        )
    return SINK_CONNECTORS[connector_name](**kwargs)
