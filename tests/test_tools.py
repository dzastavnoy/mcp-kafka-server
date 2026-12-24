"""Тесты для MCP tool handlers (mock)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from mcp_kafka_server.config import AppConfig, ConsumerConfig, KafkaConfig, ServerConfig
from mcp_kafka_server.kafka_connector import KafkaConnector
from mcp_kafka_server.tools.admin_tools import (
    cluster_info_handler,
    describe_partition_handler,
    get_cluster_health_handler,
    list_partitions_handler,
)
from mcp_kafka_server.tools.consume_tools import (
    consume_messages_handler,
    describe_consumer_group_handler,
    get_consumer_lag_handler,
    get_offsets_handler,
    get_recent_errors_handler,
    get_stuck_transactions_handler,
    tail_topic_handler,
)
from mcp_kafka_server.tools.produce_tools import (
    produce_batch_handler,
    produce_message_handler,
)
from mcp_kafka_server.tools.topic_tools import (
    create_topic_handler,
    delete_topic_handler,
    describe_topic_handler,
    list_topics_handler,
)


@pytest.fixture
def config():
    """Тестовая конфигурация."""
    return AppConfig(
        kafka=KafkaConfig(bootstrap_servers="localhost:9092"),
        consumer=ConsumerConfig(group_id="test-group"),
        server=ServerConfig(transport="stdio"),
    )


@pytest.fixture
def connector(config):
    """Тестовый коннектор с моками."""
    with patch("mcp_kafka_server.kafka_connector.Producer"), \
         patch("mcp_kafka_server.kafka_connector.AdminClient"), \
         patch("mcp_kafka_server.kafka_connector.Consumer"):
        return KafkaConnector(config)


# ============================================================
# Topic Tools
# ============================================================

class TestTopicTools:
    """Тесты инструментов работы с темами."""

    def test_list_topics_returns_dict(self, connector):
        """list_topics_handler возвращает dict с полями topics и count."""
        connector.list_topics = MagicMock(return_value=["topic-a", "topic-b"])
        result = list_topics_handler(connector)
        assert isinstance(result, dict)
        assert result["topics"] == ["topic-a", "topic-b"]
        assert result["count"] == 2

    def test_create_topic_success(self, connector):
        """create_topic_handler при успехе возвращает status=success."""
        connector.create_topic = MagicMock(return_value=True)
        result = create_topic_handler(connector, topic="test-topic")
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["topic"] == "test-topic"

    def test_create_topic_error(self, connector):
        """create_topic_handler при ошибке возвращает status=error."""
        connector.create_topic = MagicMock(side_effect=Exception("broker down"))
        result = create_topic_handler(connector, topic="test-topic")
        assert isinstance(result, dict)
        assert result["status"] == "error"
        assert "broker down" in result["error"]

    def test_delete_topic_success(self, connector):
        """delete_topic_handler при успехе возвращает status=success."""
        connector.delete_topic = MagicMock(return_value=True)
        result = delete_topic_handler(connector, topic="test-topic")
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["deleted"] is True

    def test_describe_topic_success(self, connector):
        """describe_topic_handler возвращает информацию о теме."""
        expected = {"topic": "t", "partitions": {"0": {"replicas": []}}, "partition_count": 1}
        connector.describe_topic = MagicMock(return_value=expected)
        result = describe_topic_handler(connector, topic="t")
        assert isinstance(result, dict)
        assert result["topic"] == "t"

    def test_describe_topic_error(self, connector):
        """describe_topic_handler при ошибке возвращает status=error."""
        connector.describe_topic = MagicMock(return_value={"error": "not found"})
        result = describe_topic_handler(connector, topic="missing")
        assert isinstance(result, dict)
        assert result["status"] == "error"


# ============================================================
# Produce Tools
# ============================================================

class TestProduceTools:
    """Тесты инструментов продюсирования."""

    def test_produce_message_success(self, connector):
        """produce_message_handler возвращает метаданные сообщения."""
        connector.produce_message = MagicMock(return_value={
            "topic": "t", "partition": 0, "offset": 42, "timestamp": None, "key": None,
        })
        result = produce_message_handler(connector, topic="t", value="hello")
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["offset"] == 42

    def test_produce_message_error(self, connector):
        """produce_message_handler при ошибке возвращает status=error."""
        connector.produce_message = MagicMock(side_effect=Exception("timeout"))
        result = produce_message_handler(connector, topic="t", value="hello")
        assert isinstance(result, dict)
        assert result["status"] == "error"

    def test_produce_batch_with_headers(self, connector):
        """produce_batch_handler корректно обрабатывает headers в формате dict."""
        connector.produce_message = MagicMock(return_value={
            "topic": "t", "partition": 0, "offset": 0, "timestamp": None, "key": None,
        })
        messages = [
            {"value": "msg1", "headers": {"h1": "v1"}},
            {"value": "msg2"},
        ]
        result = produce_batch_handler(connector, topic="t", messages=messages)
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["succeeded"] == 2
        assert result["total"] == 2


# ============================================================
# Consume Tools
# ============================================================

class TestConsumeTools:
    """Тесты инструментов консумирования."""

    def test_consume_messages_returns_dict(self, connector):
        """consume_messages_handler возвращает dict с сообщениями."""
        connector.consume_messages = MagicMock(return_value=[
            {"topic": "t", "partition": 0, "offset": 0, "key": None, "value": "hello", "headers": None},
        ])
        result = consume_messages_handler(connector, topic="t")
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["count"] == 1
        assert len(result["messages"]) == 1

    def test_consume_messages_empty(self, connector):
        """consume_messages_handler при пустом результате."""
        connector.consume_messages = MagicMock(return_value=[])
        result = consume_messages_handler(connector, topic="empty-topic")
        assert isinstance(result, dict)
        assert result["count"] == 0

    def test_get_offsets_success(self, connector):
        """get_offsets_handler возвращает смещения."""
        connector.get_topic_offsets = MagicMock(return_value={
            "0": {"low": 0, "high": 100, "count": 100},
        })
        result = get_offsets_handler(connector, topic="t")
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert "offsets" in result

    def test_describe_consumer_group_success(self, connector):
        """describe_consumer_group_handler возвращает данные группы."""
        connector.describe_consumer_group = MagicMock(return_value={
            "group_id": "g1", "partitions": [], "total_lag": 0,
        })
        result = describe_consumer_group_handler(connector, group_id="g1")
        assert isinstance(result, dict)
        assert result["group_id"] == "g1"

    def test_get_consumer_lag_success(self, connector):
        """get_consumer_lag_handler возвращает данные по лагу."""
        connector.get_consumer_lag = MagicMock(return_value=[
            {"group_id": "g1", "total_lag": 5, "partition_lags": []},
        ])
        result = get_consumer_lag_handler(connector)
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["count"] == 1

    def test_get_stuck_transactions_empty(self, connector):
        """get_stuck_transactions_handler при отсутствии зависших."""
        connector.get_stuck_transactions = MagicMock(return_value=[])
        result = get_stuck_transactions_handler(connector)
        assert isinstance(result, dict)
        assert result["count"] == 0

    def test_get_recent_errors_success(self, connector):
        """get_recent_errors_handler возвращает список ошибок."""
        connector.get_recent_errors = MagicMock(return_value=[
            "ERROR: connection refused",
            "ERROR: timeout",
        ])
        result = get_recent_errors_handler(connector, lines=10, source="broker_log")
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["count"] == 2

    def test_tail_topic_success(self, connector):
        """tail_topic_handler возвращает последние сообщения."""
        connector.tail_topic = MagicMock(return_value=[
            {"topic": "t", "partition": 0, "offset": 99, "key": None, "value": "last", "timestamp": 1000},
        ])
        result = tail_topic_handler(connector, topic="t")
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["count"] == 1


# ============================================================
# Admin Tools
# ============================================================

class TestAdminTools:
    """Тесты админ-инструментов."""

    def test_cluster_info_returns_dict(self, connector):
        """cluster_info_handler возвращает dict."""
        connector.cluster_info = MagicMock(return_value={
            "brokers": [{"id": 0, "host": "localhost", "port": 9092}],
            "topic_count": 3,
            "topics": ["t1", "t2", "t3"],
        })
        result = cluster_info_handler(connector)
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["broker_count"] == 1

    def test_get_cluster_health_returns_dict(self, connector):
        """get_cluster_health_handler возвращает dict."""
        connector.get_cluster_health = MagicMock(return_value={
            "broker_count": 1,
            "total_topics": 3,
            "offline_partitions": 0,
            "under_replicated_partitions": 0,
            "topic_partitions": [],
        })
        result = get_cluster_health_handler(connector)
        assert isinstance(result, dict)
        assert result["status"] == "success"

    def test_list_partitions_returns_dict(self, connector):
        """list_partitions_handler возвращает dict."""
        connector.list_partitions = MagicMock(return_value=[
            {"topic": "t", "partition": 0, "leader": 0, "replicas": [0], "isrs": [0], "status": "healthy"},
        ])
        result = list_partitions_handler(connector)
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["count"] == 1

    def test_describe_partition_returns_dict(self, connector):
        """describe_partition_handler возвращает dict."""
        connector.describe_partition = MagicMock(return_value={
            "topic": "t", "partition": 0, "leader": 0, "replicas": [0],
            "isrs": [0], "low_watermark": 0, "high_watermark": 50,
            "message_count": 50, "status": "ok",
        })
        result = describe_partition_handler(connector, topic="t", partition=0)
        assert isinstance(result, dict)
        assert result["status"] == "success"
        assert result["message_count"] == 50
