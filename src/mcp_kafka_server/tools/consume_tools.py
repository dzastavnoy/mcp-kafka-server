"""Tools для консумирования сообщений из Kafka."""

from __future__ import annotations

from typing import Any

from mcp.types import Tool, ToolAnnotations

from mcp_kafka_server.kafka_connector import KafkaConnector


def consume_messages_tool(connector: KafkaConnector) -> Tool:
    """Прочитать сообщения из Kafka-темы."""
    return Tool(
        name="kafka_consume_messages",
        description="Consume messages from a Kafka topic. Subscribes to the topic temporarily.",
        inputSchema={
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Topic to consume from",
                },
                "max_messages": {
                    "type": "integer",
                    "description": "Maximum number of messages to read (default: 100)",
                    "default": 100,
                },
                "timeout_ms": {
                    "type": "integer",
                    "description": "Poll timeout in milliseconds (default: 5000)",
                    "default": 5000,
                },
            },
            "required": ["topic"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def consume_messages_handler(
    connector: KafkaConnector,
    topic: str,
    max_messages: int = 100,
    timeout_ms: int = 5000,
) -> dict[str, Any]:
    """Handler для kafka_consume_messages."""
    try:
        messages = connector.consume_messages(
            topic=topic,
            max_messages=max_messages,
            timeout_ms=timeout_ms,
        )
        if not messages:
            return {"status": "success", "topic": topic, "count": 0, "messages": []}
        return {
            "status": "success",
            "topic": topic,
            "count": len(messages),
            "messages": messages[:20],
            "truncated": len(messages) > 20,
        }
    except Exception as e:
        return {"status": "error", "topic": topic, "error": str(e)}


def get_offsets_tool(connector: KafkaConnector) -> Tool:
    """Получить смещения (offsets) по партициям темы."""
    return Tool(
        name="kafka_get_offsets",
        description="Get earliest and latest offsets for all partitions of a topic",
        inputSchema={
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Topic name",
                },
            },
            "required": ["topic"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def get_offsets_handler(
    connector: KafkaConnector,
    topic: str,
) -> dict[str, Any]:
    """Handler для kafka_get_offsets."""
    try:
        result = connector.get_topic_offsets(topic)
        if "error" in result:
            return {"status": "error", "topic": topic, "error": result["error"]}
        return {
            "status": "success",
            "topic": topic,
            "offsets": result,
        }
    except Exception as e:
        return {"status": "error", "topic": topic, "error": str(e)}


def describe_consumer_group_tool(connector: KafkaConnector) -> Tool:
    """Описать группу консюмеров."""
    return Tool(
        name="kafka_describe_consumer_group",
        description="Describe a Kafka consumer group",
        inputSchema={
            "type": "object",
            "properties": {
                "group_id": {
                    "type": "string",
                    "description": "Consumer group ID",
                },
            },
            "required": ["group_id"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def describe_consumer_group_handler(
    connector: KafkaConnector,
    group_id: str,
) -> dict[str, Any]:
    """Handler для kafka_describe_consumer_group."""
    try:
        result = connector.describe_consumer_group(group_id)
        return result
    except Exception as e:
        return {"status": "error", "group_id": group_id, "error": str(e)}


def get_consumer_lag_tool(connector: KafkaConnector) -> Tool:
    """Метод 4: get_consumer_lag — отставание consumer-групп."""
    return Tool(
        name="kafka_get_consumer_lag",
        description="Get consumer group lag: committed offsets vs latest offsets",
        inputSchema={
            "type": "object",
            "properties": {
                "group_filter": {
                    "type": "string",
                    "description": "Filter groups by name substring",
                },
                "only_lagging": {
                    "type": "boolean",
                    "description": "Show only partitions with lag > 0",
                    "default": False,
                },
            },
            "required": [],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def get_consumer_lag_handler(
    connector: KafkaConnector,
    group_filter: str = "",
    only_lagging: bool = False,
) -> dict[str, Any]:
    """Handler для kafka_get_consumer_lag."""
    try:
        result = connector.get_consumer_lag(group_filter, only_lagging)
        if not result:
            return {"status": "success", "count": 0, "groups": []}
        return {
            "status": "success",
            "count": len(result),
            "groups": result,
        }
    except Exception as e:
        return {"status": "error", "error": str(e)}


def get_stuck_transactions_tool(connector: KafkaConnector) -> Tool:
    """Метод 5: get_stuck_transactions — зависшие транзакции."""
    return Tool(
        name="kafka_get_stuck_transactions",
        description="Find stuck transactions that may be blocking reads in read_committed mode",
        inputSchema={
            "type": "object",
            "properties": {
                "min_duration_sec": {
                    "type": "integer",
                    "description": "Minimum transaction duration in seconds to report (default: 60)",
                    "default": 60,
                },
            },
            "required": [],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def get_stuck_transactions_handler(
    connector: KafkaConnector,
    min_duration_sec: int = 60,
) -> dict[str, Any]:
    """Handler для kafka_get_stuck_transactions."""
    try:
        stuck = connector.get_stuck_transactions(min_duration_sec)
        if not stuck:
            return {"status": "success", "count": 0, "transactions": []}
        return {
            "status": "success",
            "count": len(stuck),
            "transactions": stuck,
        }
    except Exception as e:
        return {"status": "error", "error": str(e)}


def get_connectors_status_tool(connector: KafkaConnector) -> Tool:
    """Метод 6: get_connectors_status — статус коннекторов."""
    return Tool(
        name="kafka_get_connectors_status",
        description="Get status of Kafka Connect connectors (Debezium/Sink) via REST API",
        inputSchema={
            "type": "object",
            "properties": {
                "only_failed": {
                    "type": "boolean",
                    "description": "Show only failed connectors",
                    "default": False,
                },
            },
            "required": [],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def get_connectors_status_handler(
    connector: KafkaConnector,
    only_failed: bool = False,
) -> dict[str, Any]:
    """Handler для kafka_get_connectors_status."""
    try:
        result = connector.get_connectors_status(only_failed)
        if not result:
            return {"status": "success", "count": 0, "connectors": []}
        return {
            "status": "success",
            "count": len(result),
            "connectors": result,
        }
    except Exception as e:
        return {"status": "error", "error": str(e)}


def get_recent_errors_tool(connector: KafkaConnector) -> Tool:
    """Метод 7: get_recent_errors — последние ошибки."""
    return Tool(
        name="kafka_get_recent_errors",
        description="Get recent ERROR/FATAL entries from broker logs or DLQ topic",
        inputSchema={
            "type": "object",
            "properties": {
                "lines": {
                    "type": "integer",
                    "description": "Number of lines to return (default: 30)",
                    "default": 30,
                },
                "source": {
                    "type": "string",
                    "description": "Source: 'broker_log' or 'dlq'",
                    "default": "broker_log",
                },
            },
            "required": [],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def get_recent_errors_handler(
    connector: KafkaConnector,
    lines: int = 30,
    source: str = "broker_log",
) -> dict[str, Any]:
    """Handler для kafka_get_recent_errors."""
    try:
        result = connector.get_recent_errors(lines, source)
        if not result:
            return {"status": "success", "source": source, "count": 0, "errors": []}
        if isinstance(result, list) and result and "error" in result[0]:
            return {"status": "error", "source": source, "error": result[0]["error"]}
        return {
            "status": "success",
            "source": source,
            "count": len(result),
            "errors": result,
        }
    except Exception as e:
        return {"status": "error", "source": source, "error": str(e)}


def tail_topic_tool(connector: KafkaConnector) -> Tool:
    """Метод 8: tail_topic — просмотр последних сообщений."""
    return Tool(
        name="kafka_tail_topic",
        description="View latest messages in a topic without shifting consumer offsets",
        inputSchema={
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Topic name",
                },
                "limit": {
                    "type": "integer",
                    "description": "Max messages to return (default: 10, max: 20)",
                    "default": 10,
                },
                "partition": {
                    "type": "integer",
                    "description": "Optional partition to tail (all if not specified)",
                },
            },
            "required": ["topic"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def tail_topic_handler(
    connector: KafkaConnector,
    topic: str,
    limit: int = 10,
    partition: int | None = None,
) -> dict[str, Any]:
    """Handler для kafka_tail_topic."""
    try:
        messages = connector.tail_topic(topic, limit, partition)
        if not messages:
            return {"status": "success", "topic": topic, "count": 0, "messages": []}
        if isinstance(messages[0], dict) and "error" in messages[0]:
            return {"status": "error", "topic": topic, "error": messages[0]["error"]}
        return {
            "status": "success",
            "topic": topic,
            "count": len(messages),
            "messages": messages,
        }
    except Exception as e:
        return {"status": "error", "topic": topic, "error": str(e)}


def get_all_consume_tools(connector: KafkaConnector) -> list[Tool]:
    """Вернуть все инструменты для консумирования."""
    return [
        consume_messages_tool(connector),
        get_offsets_tool(connector),
        describe_consumer_group_tool(connector),
        get_consumer_lag_tool(connector),
        get_stuck_transactions_tool(connector),
        get_connectors_status_tool(connector),
        get_recent_errors_tool(connector),
        tail_topic_tool(connector),
    ]


def get_all_consume_handlers() -> dict:
    """Вернуть словарь handler-функций для консумирования."""
    return {
        "kafka_consume_messages": consume_messages_handler,
        "kafka_get_offsets": get_offsets_handler,
        "kafka_describe_consumer_group": describe_consumer_group_handler,
        "kafka_get_consumer_lag": get_consumer_lag_handler,
        "kafka_get_stuck_transactions": get_stuck_transactions_handler,
        "kafka_get_connectors_status": get_connectors_status_handler,
        "kafka_get_recent_errors": get_recent_errors_handler,
        "kafka_tail_topic": tail_topic_handler,
    }
