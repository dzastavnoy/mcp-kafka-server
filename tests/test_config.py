"""Тесты для модуля конфигурации."""

from __future__ import annotations

import os
from unittest.mock import patch

from mcp_kafka_server.config import KafkaConfig, load_config


class TestLoadConfigFromEnv:
    """Тесты загрузки из переменных окружения."""

    def test_default_config(self):
        """Конфигурация по умолчанию."""
        with patch.dict(os.environ, {}, clear=True):
            config = load_config()
            assert config.kafka.bootstrap_servers == "localhost:9092"
            assert config.kafka.client_id == "mcp-kafka-server"
            assert config.server.transport == "stdio"

    def test_env_override(self):
        """Переменные окружения переопределяют дефолты."""
        with patch.dict(
            os.environ,
            {
                "KAFKA_BOOTSTRAP_SERVERS": "kafka:9092",
                "KAFKA_CLIENT_ID": "test-client",
                "MCP_TRANSPORT": "sse",
                "MCP_PORT": "9999",
            },
        ):
            config = load_config()
            assert config.kafka.bootstrap_servers == "kafka:9092"
            assert config.kafka.client_id == "test-client"
            assert config.server.transport == "sse"
            assert config.server.port == 9999


class TestKafkaConfigToDict:
    """Тесты преобразования KafkaConfig в словарь."""

    def test_basic(self):
        """Базовое преобразование."""
        cfg = KafkaConfig(bootstrap_servers="localhost:9092", client_id="test")
        result = cfg.to_kafka_config()
        assert result["bootstrap.servers"] == "localhost:9092"
        assert result["client.id"] == "test"

    def test_with_security(self):
        """Преобразование с настройками безопасности."""
        cfg = KafkaConfig(
            bootstrap_servers="localhost:9092",
            security_protocol="SASL_SSL",
            sasl_mechanism="PLAIN",
            sasl_username="user",
            sasl_password="pass",
        )
        result = cfg.to_kafka_config()
        assert result["security.protocol"] == "SASL_SSL"
        assert result["sasl.mechanism"] == "PLAIN"
        assert result["sasl.username"] == "user"
        assert result["sasl.password"] == "pass"
