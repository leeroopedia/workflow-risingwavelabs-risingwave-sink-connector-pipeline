"""Sink connector definitions and configuration builders."""

from src.connectors.registry import SINK_CONNECTORS, get_connector_config
from src.connectors.base import SinkConnectorConfig

__all__ = ["SINK_CONNECTORS", "get_connector_config", "SinkConnectorConfig"]
