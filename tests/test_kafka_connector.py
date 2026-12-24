"""Тесты для Kafka Connector (mock)."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from mcp_kafka_server.config import AppConfig, ConsumerConfig, KafkaConfig, ServerConfig
from mcp_kafka_server.kafka_connector import KafkaConnector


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


class TestKafkaConnectorInitialization:
    """Тесты инициализации коннектора."""

    def test_producer_initialized(self, connector):
        """Producer инициализируется при первом обращении."""
        producer = connector.producer
        assert producer is not None

    def test_admin_client_initialized(self, connector):
        """AdminClient инициализируется при первом обращении."""
        admin = connector.admin_client
        assert admin is not None

    def test_consumer_initialized(self, connector):
        """Consumer инициализируется при первом обращении."""
        consumer = connector.consumer
        assert consumer is not None


class TestKafkaConnectorClose:
    """Тесты освобождения ресурсов."""

    def test_close_releases_resources(self, config):
        """close() освобождает ресурсы."""
        connector = KafkaConnector(config)
        # Инициализируем все компоненты
        _ = connector.producer
        _ = connector.admin_client
        _ = connector.consumer
        # Закрываем
        connector.close()
        # После закрытия должен создаться новый
        new_producer = connector.producer
        assert new_producer is not None
