"""Tools для продюсирования сообщений в Kafka."""

from __future__ import annotations

from typing import Any

from mcp.types import Tool, ToolAnnotations

from mcp_kafka_server.kafka_connector import KafkaConnector


def produce_message_tool(connector: KafkaConnector) -> Tool:
    """Отправить сообщение в Kafka-тему."""
    return Tool(
        name="kafka_produce_message",
        description="Produce a single message to a Kafka topic with optional key and headers",
        inputSchema={
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Target topic name",
                },
                "value": {
                    "type": "string",
                    "description": "Message value (body)",
                },
                "key": {
                    "type": "string",
                    "description": "Optional message key for partitioning",
                },
                "headers": {
                    "type": "object",
                    "description": "Optional headers as key-value pairs (all values become strings)",
                    "additionalProperties": {"type": "string"},
                },
                "partition": {
                    "type": "integer",
                    "description": "Optional target partition (-1 for auto)",
                },
                "timestamp": {
                    "type": "integer",
                    "description": "Optional message timestamp (milliseconds since epoch, 0 for current time)",
                },
            },
            "required": ["topic", "value"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=False,
            destructiveHint=True,
        ),
    )


def produce_message_handler(
    connector: KafkaConnector,
    topic: str,
    value: str,
    key: str | None = None,
    headers: dict[str, str] | None = None,
    partition: int | None = None,
    timestamp: int | None = None,
) -> dict[str, Any]:
    """Handler для kafka_produce_message."""
    try:
        hdrs = [(k, v.encode("utf-8")) for k, v in (headers or {}).items()]
        result = connector.produce_message(
            topic=topic,
            value=value,
            key=key,
            headers=hdrs if hdrs else None,
            partition=partition,
            timestamp=timestamp,
        )
        return {"status": "success", **result}
    except Exception as e:
        return {"status": "error", "topic": topic, "error": str(e)}


def produce_batch_tool(connector: KafkaConnector) -> Tool:
    """Отправить пакет сообщений в Kafka-тему."""
    return Tool(
        name="kafka_produce_batch",
        description="Produce a batch of messages to a Kafka topic",
        inputSchema={
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Target topic name",
                },
                "messages": {
                    "type": "array",
                    "description": "Array of message objects",
                    "items": {
                        "type": "object",
                        "properties": {
                            "value": {"type": "string"},
                            "key": {"type": "string"},
                            "headers": {
                                "type": "object",
                                "additionalProperties": {"type": "string"},
                            },
                            "partition": {"type": "integer"},
                            "timestamp": {"type": "integer"},
                        },
                        "required": ["value"],
                    },
                },
            },
            "required": ["topic", "messages"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=False,
            destructiveHint=True,
        ),
    )


def produce_batch_handler(
    connector: KafkaConnector,
    topic: str,
    messages: list[dict[str, Any]],
) -> dict[str, Any]:
    """Handler для kafka_produce_batch."""
    try:
        results = connector.produce_batch(topic, messages)
        ok = sum(1 for r in results if r["status"] == "ok")
        err = sum(1 for r in results if r["status"] == "error")
        error_details = [r.get("error") for r in results if r["status"] == "error"]
        return {
            "status": "success",
            "topic": topic,
            "total": len(results),
            "succeeded": ok,
            "failed": err,
            "details": results,
            "errors": error_details[:5] if err > 0 else [],
        }
    except Exception as e:
        return {"status": "error", "topic": topic, "error": str(e)}


def get_all_produce_tools(connector: KafkaConnector) -> list[Tool]:
    """Вернуть все инструменты для продюсирования."""
    return [
        produce_message_tool(connector),
        produce_batch_tool(connector),
    ]


def get_all_produce_handlers() -> dict:
    """Вернуть словарь handler-функций для продюсирования."""
    return {
        "kafka_produce_message": produce_message_handler,
        "kafka_produce_batch": produce_batch_handler,
    }
