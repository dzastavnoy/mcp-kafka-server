# MCP Server for Apache Kafka

MCP-сервер для интеграции с Apache Kafka. Предоставляет инструменты для работы с темами, продюсирования и консумирования сообщений через Model Context Protocol.

## Возможности

- 📋 **Управление темами** — создание, удаление, перечисление, получение описания
- 📤 **Продюсирование сообщений** — отправка в темы с поддержкой key/value
- 📥 **Консумирование сообщений** — чтение сообщений из тем с фильтрацией
- 🔍 **Диагностика кластера** — здоровье, проблемные партиции, lag транзакции
- 🔗 **Kafka Connect + Debezium** — CDC из PostgreSQL (MySQL в планах)
- 📊 **Просмотр данных** — tail темы, DLQ, recent errors
- 🌐 **Web UI** — Kafka Topics UI для управления темами

## Быстрый старт

### Установка

```bash
# Клонирование
git clone <repo-url>
cd mcp-kafka-server

# Установка зависимостей
pip install -e ".[dev]"

# Установка pre-commit
pre-commit install
```

### Конфигурация

Создайте файл `config.yaml`:

```yaml
kafka:
  bootstrap_servers: "localhost:9092"
  client_id: "mcp-kafka-server"

consumer:
  group_id: "mcp-server-group"
  auto_offset_reset: "earliest"
  enable_auto_commit: false

server:
  transport: "stdio"  # или "sse" для HTTP
  host: "0.0.0.0"
  port: 8000
```

### Запуск

```bash
# Через CLI
mcp-kafka-server

# Или напрямую
python -m src.mcp_kafka_server.server

# С SSE-транспортом
python -m src.mcp_kafka_server.server --transport sse --port 8000
```

### Использование с GigaCode / Claude Desktop

Добавьте в конфигурацию MCP-клиента:

```json
{
  "mcpServers": {
    "kafka": {
      "command": "python",
      "args": ["-m", "src.mcp_kafka_server.server"],
      "env": {
        "KAFKA_CONFIG_PATH": "./config.yaml"
      }
    }
  }
}
```

## Доступные инструменты

### Управление темами
| Инструмент | Описание |
|---|---|
| `kafka_list_topics` | Перечислить все темы |
| `kafka_create_topic` | Создать новую тему |
| `kafka_delete_topic` | Удалить тему |
| `kafka_describe_topic` | Получить описание темы |

### Продюсирование
| Инструмент | Описание |
|---|---|
| `kafka_produce_message` | Отправить сообщение в тему |
| `kafka_produce_batch` | Отправить пакет сообщений |

### Консумирование
| Инструмент | Описание |
|---|---|
| `kafka_consume_messages` | Прочитать сообщения из темы |
| `kafka_get_offsets` | Получить смещения по партициям |
| `kafka_describe_consumer_group` | Описать группу консюмеров |
| `kafka_get_consumer_lag` | Отставание consumer-групп |
| `kafka_tail_topic` | Просмотр последних сообщений |

### Диагностика (Spec Methods 1-8)
| Инструмент | Описание |
|---|---|
| `kafka_get_cluster_health` | Статус брокеров, проблемные партиции |
| `kafka_list_partitions` | Список партиций с фильтрацией |
| `kafka_describe_partition` | Детали партиции (лидер, ISR, оффсеты) |
| `kafka_get_stuck_transactions` | Зависшие транзакции |
| `kafka_get_connectors_status` | Статус коннекторов Kafka Connect |
| `kafka_get_recent_errors` | Последние ошибки из логов/DLQ |

### Администрирование
| Инструмент | Описание |
|---|---|
| `kafka_cluster_info` | Информация о кластере |

## Docker-инфраструктура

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
      └── kafka-init (seed data)
```

### Быстрый старт

```bash
# 1. Скачать Debezium JARы (требуется интернет)
.\scripts\download-connectors.ps1

# 2. Собрать образ с Debezium
docker-compose build kafka-connect

# 3. Запустить всё
docker-compose up -d
```

### Сервисы

| Сервис | Порт | Описание |
|--------|------|----------|
| kafka | 9092 | Брокер Kafka (KRaft) |
| kafka-connect | 8083 | Kafka Connect + Debezium |
| postgres | 5432 | PostgreSQL для CDC |
| kafka-ui | 8001 | Web UI |
| kafka-server | 8000 | MCP Server |

## Лицензия

MIT
