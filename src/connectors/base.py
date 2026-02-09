"""
Base classes for sink connector configuration.

Provides the data model for defining sink connectors with their
connection parameters, supported modes, and SQL generation.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class SinkType(Enum):
    """Delivery mode for a sink connector."""
    UPSERT = "upsert"
    APPEND_ONLY = "append-only"


class SinkEncode(Enum):
    """Encoding format for sink output."""
    JSON = "JSON"
    PROTOBUF = "PROTOBUF"
    AVRO = "AVRO"
    TEMPLATE = "TEMPLATE"


@dataclass
class SinkConnectorConfig:
    """Configuration for a single sink connector instance.

    Attributes:
        connector: The connector type identifier (e.g., 'jdbc', 'elasticsearch').
        sink_type: Delivery mode - upsert or append-only.
        properties: Connector-specific key-value configuration properties.
        primary_key: Column name for the primary key (required for upsert).
        force_append_only: Force append-only mode even if the connector
            supports upsert.
        format_clause: Optional FORMAT ... ENCODE ... SQL clause.
    """
    connector: str
    sink_type: SinkType = SinkType.APPEND_ONLY
    properties: dict = field(default_factory=dict)
    primary_key: Optional[str] = None
    force_append_only: bool = False
    format_clause: Optional[str] = None

    def build_with_clause(self) -> str:
        """Generate the WITH (...) clause for a CREATE SINK statement.

        Returns:
            SQL string for the WITH clause contents.
        """
        parts = [f"connector = '{self.connector}'"]

        for key, value in self.properties.items():
            parts.append(f"'{key}' = '{value}'" if "." in key else f"{key} = '{value}'")

        parts.append(f"type = '{self.sink_type.value}'")

        if self.primary_key:
            parts.append(f"primary_key = '{self.primary_key}'")

        if self.force_append_only:
            parts.append("force_append_only = 'true'")

        return ",\n    ".join(parts)

    def build_create_sink_sql(
        self,
        sink_name: str,
        source_name: str,
    ) -> str:
        """Generate a complete CREATE SINK SQL statement.

        Args:
            sink_name: Name for the new sink.
            source_name: Materialized view or table to read from.

        Returns:
            Complete SQL CREATE SINK statement.
        """
        with_clause = self.build_with_clause()
        sql = (
            f"CREATE SINK {sink_name}\n"
            f"FROM {source_name} WITH (\n"
            f"    {with_clause}\n"
            f")"
        )
        if self.format_clause:
            sql += f" {self.format_clause}"
        sql += ";"
        return sql
