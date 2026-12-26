"""Конфигурация MCP-сервера и Kafka-подключения."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import yaml


@dataclass
class KafkaConfig:
    """Конфигурация подключения к Kafka."""

    bootstrap_servers: str = "localhost:9092"
    client_id: str = "mcp-kafka-server"
    security_protocol: Optional[str] = None
    sasl_mechanism: Optional[str] = None
    sasl_username: Optional[str] = None
    sasl_password: Optional[str] = None

    def to_kafka_config(self) -> dict:
        """Преобразовать в словарь для confluent-kafka."""
        cfg: dict = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
        }
        if self.security_protocol:
            cfg["security.protocol"] = self.security_protocol
        if self.sasl_mechanism:
            cfg["sasl.mechanism"] = self.sasl_mechanism
        if self.sasl_username:
            cfg["sasl.username"] = self.sasl_username
        if self.sasl_password:
            cfg["sasl.password"] = self.sasl_password
        return cfg


@dataclass
class ConsumerConfig:
    """Конфигурация консюмера."""

    group_id: str = "mcp-server-group"
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False
    max_poll_records: int = 500

    def __post_init__(self):
        """Валидация параметров после инициализации."""
        if self.max_poll_records is not None and self.max_poll_records < 1:
            self.max_poll_records = 500


@dataclass
class ServerConfig:
    """Конфигурация MCP-сервера."""

    transport: str = "stdio"  # stdio или sse
    host: str = "0.0.0.0"
    port: int = 8000


@dataclass
class AppConfig:
    """Полная конфигурация приложения."""

    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    consumer: ConsumerConfig = field(default_factory=ConsumerConfig)
    server: ServerConfig = field(default_factory=ServerConfig)


def load_config(path: Optional[str] = None) -> AppConfig:
    """Загрузить конфигурацию из YAML-файла или переменных окружения."""
    config = AppConfig()

    if path:
        config_path = Path(path)
        if config_path.exists():
            with open(config_path, "r", encoding="utf-8") as f:
                data = yaml.safe_load(f) or {}
            config = _config_from_dict(data)
            return config

    config = _config_from_env(config)
    return config


def _config_from_dict(data: dict) -> AppConfig:
    """Создать AppConfig из словаря YAML."""
    kafka_data = data.get("kafka", {})
    consumer_data = data.get("consumer", {})
    server_data = data.get("server", {})

    kafka = KafkaConfig(
        bootstrap_servers=kafka_data.get("bootstrap_servers", "localhost:9092"),
        client_id=kafka_data.get("client_id", "mcp-kafka-server"),
        security_protocol=kafka_data.get("security_protocol"),
        sasl_mechanism=kafka_data.get("sasl_mechanism"),
        sasl_username=kafka_data.get("sasl_username"),
        sasl_password=kafka_data.get("sasl_password"),
    )
    consumer = ConsumerConfig(
        group_id=consumer_data.get("group_id", "mcp-server-group"),
        auto_offset_reset=consumer_data.get("auto_offset_reset", "earliest"),
        enable_auto_commit=consumer_data.get("enable_auto_commit", False),
        max_poll_records=consumer_data.get("max_poll_records", 500),
    )
    server = ServerConfig(
        transport=server_data.get("transport", "stdio"),
        host=server_data.get("host", "0.0.0.0"),
        port=server_data.get("port", 8000),
    )
    return AppConfig(kafka=kafka, consumer=consumer, server=server)


def _config_from_env(current: AppConfig) -> AppConfig:
    """Переопределить конфигурацию переменными окружения."""
    if bs := os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        current.kafka.bootstrap_servers = bs
    if cid := os.environ.get("KAFKA_CLIENT_ID"):
        current.kafka.client_id = cid
    if sp := os.environ.get("KAFKA_SECURITY_PROTOCOL"):
        current.kafka.security_protocol = sp
    if sg := os.environ.get("KAFKA_CONSUMER_GROUP"):
        current.consumer.group_id = sg
    if aor := os.environ.get("KAFKA_AUTO_OFFSET_RESET"):
        current.consumer.auto_offset_reset = aor
    if mt := os.environ.get("MCP_TRANSPORT"):
        current.server.transport = mt
    if mh := os.environ.get("MCP_HOST"):
        current.server.host = mh
    if mp := os.environ.get("MCP_PORT"):
        current.server.port = int(mp)
    return current
