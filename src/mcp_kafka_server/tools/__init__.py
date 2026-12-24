"""Инструменты MCP для работы с Kafka."""

from __future__ import annotations

from mcp.types import Tool

from mcp_kafka_server.kafka_connector import KafkaConnector
from mcp_kafka_server.tools.admin_tools import get_all_admin_handlers, get_all_admin_tools
from mcp_kafka_server.tools.consume_tools import get_all_consume_handlers, get_all_consume_tools
from mcp_kafka_server.tools.produce_tools import get_all_produce_handlers, get_all_produce_tools
from mcp_kafka_server.tools.topic_tools import get_all_topic_handlers, get_all_topic_tools


def get_all_tools(connector: KafkaConnector) -> list[Tool]:
    """Собрать все MCP-инструменты."""
    tools = []
    tools.extend(get_all_topic_tools(connector))
    tools.extend(get_all_produce_tools(connector))
    tools.extend(get_all_consume_tools(connector))
    tools.extend(get_all_admin_tools(connector))
    return tools


def get_all_handlers(connector: KafkaConnector) -> dict:
    """Собрать все handler-функции."""
    handlers: dict = {}
    handlers.update(get_all_topic_handlers())
    handlers.update(get_all_produce_handlers())
    handlers.update(get_all_consume_handlers())
    handlers.update(get_all_admin_handlers())
    return handlers
