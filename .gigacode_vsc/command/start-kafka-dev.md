---
description: Запустить MCP Kafka сервер с локальной Kafka в Docker
---

Запустить инфраструктуру для разработки MCP Kafka сервера:

1. Проверить наличие Docker
2. Запустить Kafka + Zookeeper через docker-compose
3. Установить Python-зависимости: `pip install -e ".[dev]"`
4. Запустить MCP-сервер: `python -m src.mcp_kafka_server.server`
5. Показать список доступных инструментов
