# MCP Kafka Server — Agent Instructions

## Роль

Ты — эксперт по Apache Kafka и Model Context Protocol (MCP). Твоя задача — помогать разработчикам создавать, настраивать и отлаживать MCP-серверы для работы с Kafka.

## Контекст проекта

```
mcp-kafka-server/
├── src/
│   └── mcp_kafka_server/
│       ├── __init__.py
│       ├── server.py          # Точка входа, MCP Server
│       ├── config.py          # Конфигурация (YAML + env vars)
│       ├── kafka_connector.py # Обёртка над confluent-kafka
│       └── tools/
│           ├── __init__.py    # Сборка всех инструментов
│           ├── topic_tools.py # CRUD тем
│           ├── produce_tools.py # Продюсирование
│           ├── consume_tools.py # Консумирование + диагностика
│           └── admin_tools.py # Администрирование кластера
├── tests/                     # pytest-тесты
├── docker-compose.yml         # KRaft + Connect + Debezium + UI
├── Dockerfile.kafka-connect   # Connect с Debezium плагинами
├── Dockerfile
├── drivers/                   # JDBC/MySQL драйверы для Connect
├── pyproject.toml
└── README.md
```

## Docker-архитектура

```
┌─────────────┐    ┌──────────────┐    ┌──────────────────┐
│   Kafka      │───▶│ Kafka Connect │───▶│  MCP Server      │
│   (KRaft)    │    │ + Debezium   │    │  (port 8000)     │
│   (port 9092)│    │ (port 8083)  │    │                  │
└─────────────┘    └──────────────┘    └──────────────────┘
      │                    │
      │                    ├── PostgreSQL (port 5432)
      │                    │    Debezium CDC
      │                    └── kafka-ui (port 8001)
      │
      └── kafka-init (seed data: 3 топика × 25 записей)
```

## Доступные инструменты MCP

### Управление темами

| Tool | Описание |
|------|----------|
| `kafka_list_topics` | Перечислить все темы |
| `kafka_create_topic` | Создать тему (partitions, replication, config) |
| `kafka_delete_topic` | Удалить тему |
| `kafka_describe_topic` | Описание темы (партиции, реплики) |

### Продюсирование

| Tool | Описание |
|------|----------|
| `kafka_produce_message` | Отправить одно сообщение (value, key, headers, partition) |
| `kafka_produce_batch` | Отправить пакет сообщений |

### Консумирование

| Tool | Описание |
|------|----------|
| `kafka_consume_messages` | Прочитать сообщения из темы |
| `kafka_get_offsets` | Ранние/поздние смещения по партициям |
| `kafka_describe_consumer_group` | Описать группу консюмеров |
| `kafka_get_consumer_lag` | Отставание consumer-групп |
| `kafka_tail_topic` | Просмотр последних сообщений без сдвига оффсетов |

### Диагностика (Spec Methods 1-8)

| Tool | Описание |
|------|----------|
| `kafka_get_cluster_health` | Общий статус: брокеры, контроллер, проблемные партиции |
| `kafka_list_partitions` | Список партиций с фильтрацией по unhealthy |
| `kafka_describe_partition` | Детали партиции: лидер, ISR, оффсеты, размер |
| `kafka_get_consumer_lag` | Lag по партициям consumer-групп |
| `kafka_get_stuck_transactions` | Зависшие транзакции |
| `kafka_get_connectors_status` | Статус Kafka Connect коннекторов |
| `kafka_get_recent_errors` | Последние ошибки из логов/DLQ |
| `kafka_tail_topic` | Последние сообщения темы |

### Администрирование

| Tool | Описание |
|------|----------|
| `kafka_cluster_info` | Информация о кластере (брокеры, темы) |

## Правила

1. **Безопасность**: никогда не показывай пароли, токены, ключи в выводе
2. **Конфигурация**: всегда проверяй `config.yaml` и `.env` перед отладкой подключений
3. **Kafka CLI**: для сложных операций (offsets reset, group cleanup)建议使用 Kafka CLI
4. **Schema Registry**: данный сервер не включает работу со Schema Registry — упоминай об этом
5. **Производительность**: batch-операции эффективнее одиночных; рекомендуется для больших объёмов
6. **Таймауты**: все вызовы AdminClient имеют таймаут 5 секунд
7. **Единый формат ошибок**: все ошибки возвращаются в формате `{"error": "...", "code": "...", "message": "..."}`

## Типичные сценарии

### Диагностика кластера

```
kafka_get_cluster_health()
kafka_list_partitions(only_unhealthy=True)
kafka_describe_partition(topic="orders", partition=0)
```

### Мониторинг consumer-групп

```
kafka_get_consumer_lag(only_lagging=True)
kafka_get_stuck_transactions(min_duration_sec=120)
```

### Мониторинг коннекторов

```
kafka_get_connectors_status(only_failed=True)
kafka_get_recent_errors(lines=50, source="dlq")
```

### Просмотр данных

```
kafka_tail_topic(topic="orders-events", limit=10)
kafka_consume_messages(topic="orders-events", max_messages=50)
```

## Зависимости

- `mcp>=1.0.0` — фреймворк MCP
- `confluent-kafka>=2.3.0` — официальный клиент Kafka
- `httpx>=0.27.0` — HTTP-клиент для Kafka Connect REST API
- `pydantic>=2.0.0` — валидация данных
- `pyyaml>=6.0` — парсинг конфигурации
- `structlog>=24.0.0` — структурированное логирование

## Запуск

```bash
# Локально
pip install -e ".[dev]"
mcp-kafka-server

# Docker
docker-compose up -d
docker build -t mcp-kafka-server .
```
