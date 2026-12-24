"""Tools для администрирования кластера Kafka."""

from __future__ import annotations

from typing import Any

from mcp.types import Tool, ToolAnnotations

from mcp_kafka_server.kafka_connector import KafkaConnector


def cluster_info_tool(connector: KafkaConnector) -> Tool:
    """Получить информацию о кластере Kafka."""
    return Tool(
        name="kafka_cluster_info",
        description="Get information about the Kafka cluster including brokers and topics",
        inputSchema={
            "type": "object",
            "properties": {
                "description": {
                    "type": "string",
                    "description": "Optional description for logging",
                },
            },
            "required": [],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def cluster_info_handler(
    connector: KafkaConnector,
    description: str = "",
) -> dict[str, Any]:
    """Handler для kafka_cluster_info."""
    try:
        info = connector.cluster_info()
        return {
            "status": "success",
            "brokers": info["brokers"],
            "broker_count": len(info["brokers"]),
            "topic_count": info["topic_count"],
            "topics": info["topics"][:20],
            "topics_truncated": info["topic_count"] > 20,
        }
    except Exception as e:
        return {"status": "error", "error": str(e)}


def get_cluster_health_tool(connector: KafkaConnector) -> Tool:
    """Метод 1: get_cluster_health — общий статус кластера."""
    return Tool(
        name="kafka_get_cluster_health",
        description="Get overall cluster health: broker status, controller, offline/under-replicated partitions",
        inputSchema={
            "type": "object",
            "properties": {},
            "required": [],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def get_cluster_health_handler(connector: KafkaConnector) -> dict[str, Any]:
    """Handler для kafka_get_cluster_health."""
    try:
        health = connector.get_cluster_health()
        unhealthy = [
            tp for tp in health.get("topic_partitions", [])
            if tp["status"] != "ok"
        ]
        return {
            "status": "success",
            "broker_count": health.get("broker_count", 0),
            "total_topics": health.get("total_topics", 0),
            "offline_partitions": health.get("offline_partitions", 0),
            "under_replicated_partitions": health.get("under_replicated_partitions", 0),
            "unhealthy_partition_count": len(unhealthy),
            "unhealthy_partitions": unhealthy[:20],
        }
    except Exception as e:
        return {"status": "error", "error": str(e)}


def list_partitions_tool(connector: KafkaConnector) -> Tool:
    """Метод 2: list_partitions — список партиций с фильтрацией."""
    return Tool(
        name="kafka_list_partitions",
        description="List partitions with optional topic filter and unhealthy-only mode",
        inputSchema={
            "type": "object",
            "properties": {
                "topic_filter": {
                    "type": "string",
                    "description": "Filter topics by name substring",
                },
                "only_unhealthy": {
                    "type": "boolean",
                    "description": "Show only unhealthy partitions (no leader or under-replicated)",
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


def list_partitions_handler(
    connector: KafkaConnector,
    topic_filter: str = "",
    only_unhealthy: bool = False,
) -> dict[str, Any]:
    """Handler для kafka_list_partitions."""
    try:
        partitions = connector.list_partitions(topic_filter, only_unhealthy)
        if not partitions:
            return {"status": "success", "count": 0, "partitions": []}
        return {
            "status": "success",
            "count": len(partitions),
            "partitions": partitions,
        }
    except Exception as e:
        return {"status": "error", "error": str(e)}


def describe_partition_tool(connector: KafkaConnector) -> Tool:
    """Метод 3: describe_partition — детальная диагностика партиции."""
    return Tool(
        name="kafka_describe_partition",
        description="Detailed diagnostics of a partition: leader, ISR, offsets, message count",
        inputSchema={
            "type": "object",
            "properties": {
                "topic": {
                    "type": "string",
                    "description": "Topic name",
                },
                "partition": {
                    "type": "integer",
                    "description": "Partition number",
                },
            },
            "required": ["topic", "partition"],
        },
        annotations=ToolAnnotations(
            readOnlyHint=True,
            destructiveHint=False,
        ),
    )


def describe_partition_handler(
    connector: KafkaConnector,
    topic: str,
    partition: int,
) -> dict[str, Any]:
    """Handler для kafka_describe_partition."""
    try:
        info = connector.describe_partition(topic, partition)
        if "error" in info:
            return {"status": "error", "topic": topic, "partition": partition, "error": info["error"]}
        # Remove 'status' from info to avoid conflict with handler's status
        partition_info = {k: v for k, v in info.items() if k != "status"}
        return {
            "status": "success",
            "topic": topic,
            "partition": partition,
            **partition_info,
        }
    except Exception as e:
        return {"status": "error", "topic": topic, "partition": partition, "error": str(e)}


def get_all_admin_tools(connector: KafkaConnector) -> list[Tool]:
    """Вернуть все админ-инструменты."""
    return [
        cluster_info_tool(connector),
        get_cluster_health_tool(connector),
        list_partitions_tool(connector),
        describe_partition_tool(connector),
    ]


def get_all_admin_handlers() -> dict:
    """Вернуть словарь handler-функций для администрирования."""
    return {
        "kafka_cluster_info": cluster_info_handler,
        "kafka_get_cluster_health": get_cluster_health_handler,
        "kafka_list_partitions": list_partitions_handler,
        "kafka_describe_partition": describe_partition_handler,
    }
