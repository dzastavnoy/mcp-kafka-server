"""Tools для работы с темами Kafka."""

from __future__ import annotations

from typing import Any

from mcp.types import Tool, ToolAnnotations

from mcp_kafka_server.kafka_connector import KafkaConnector


def list_topics_tool(connector: KafkaConnector) -> Tool:
    """Перечислить все темы в кластере Kafka."""
    return Tool(
        name="kafka_list_topics",
        description="List all Kafka topics in the cluster",
        inputSchema={
            "type": "object",
            "properties": {
                "description": {
                    "type": "string",
                    "description": "Optional description for logging",
                }
            },
            "required": [],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def list_topics_handler(
    connector: KafkaConnector,
    description: str = "",
) -> dict[str, Any]:
    """Handler для kafka_list_topics."""
    topics = connector.list_topics()
    result: dict[str, Any] = {
        "topics": topics,
        "count": len(topics),
    }
    if description:
        result["note"] = description
    return result


def create_topic_tool(connector: KafkaConnector) -> Tool:
    """Создать новую тему в Kafka."""
    return Tool(
        name="kafka_create_topic",
        description="Create a new Kafka topic with specified configuration",
        inputSchema={
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Name of the topic to create",
                },
                "num_partitions": {
                    "type": "integer",
                    "description": "Number of partitions (default: 1)",
                    "default": 1,
                },
                "replication_factor": {
                    "type": "integer",
                    "description": "Replication factor (default: 1)",
                    "default": 1,
                },
                "config": {
                    "type": "object",
                    "description": "Additional topic config (e.g., retention.ms)",
                    "additionalProperties": {"type": "string"},
                },
            },
            "required": ["topic"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=False,
            destructiveHint=True,
        ),
    )


def create_topic_handler(
    connector: KafkaConnector,
    topic: str,
    num_partitions: int = 1,
    replication_factor: int = 1,
    config: dict | None = None,
) -> dict[str, Any]:
    """Handler для kafka_create_topic."""
    try:
        success = connector.create_topic(
            topic=topic,
            num_partitions=num_partitions,
            replication_factor=replication_factor,
            config=config,
        )
        return {"status": "success", "topic": topic, "created": success}
    except Exception as e:
        return {"status": "error", "topic": topic, "error": str(e)}


def delete_topic_tool(connector: KafkaConnector) -> Tool:
    """Удалить тему в Kafka."""
    return Tool(
        name="kafka_delete_topic",
        description="Delete an existing Kafka topic",
        inputSchema={
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Name of the topic to delete",
                },
            },
            "required": ["topic"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=False,
            destructiveHint=True,
        ),
    )


def delete_topic_handler(
    connector: KafkaConnector,
    topic: str,
) -> dict[str, Any]:
    """Handler для kafka_delete_topic."""
    try:
        success = connector.delete_topic(topic)
        if success:
            return {"status": "success", "topic": topic, "deleted": True}
        return {"status": "not_found", "topic": topic, "deleted": False}
    except Exception as e:
        return {"status": "error", "topic": topic, "error": str(e)}


def describe_topic_tool(connector: KafkaConnector) -> Tool:
    """Получить описание темы Kafka."""
    return Tool(
        name="kafka_describe_topic",
        description="Get detailed information about a Kafka topic including partitions and replicas",
        inputSchema={
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Name of the topic to describe",
                },
            },
            "required": ["topic"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def describe_topic_handler(
    connector: KafkaConnector,
    topic: str,
) -> dict[str, Any]:
    """Handler для kafka_describe_topic."""
    try:
        info = connector.describe_topic(topic)
        if "error" in info:
            return {"status": "error", "topic": topic, "error": info["error"]}
        return {"status": "success", "topic": topic, "info": info}
    except Exception as e:
        return {"status": "error", "topic": topic, "error": str(e)}


def get_all_topic_tools(connector: KafkaConnector) -> list[Tool]:
    """Вернуть все инструменты для работы с темами."""
    return [
        list_topics_tool(connector),
        create_topic_tool(connector),
        delete_topic_tool(connector),
        describe_topic_tool(connector),
    ]


def get_all_topic_handlers() -> dict:
    """Вернуть словарь handler-функций для тем."""
    return {
        "kafka_list_topics": list_topics_handler,
        "kafka_create_topic": create_topic_handler,
        "kafka_delete_topic": delete_topic_handler,
        "kafka_describe_topic": describe_topic_handler,
    }
