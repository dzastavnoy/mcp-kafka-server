# Установка Debezium Connectors

## Что уже есть

Образ `debezium/connect:2.5` уже включает все Debezium коннекторы:
- ✅ PostgreSQL CDC
- ✅ MySQL CDC
- ✅ MongoDB CDC
- ✅ SQL Server CDC
- ✅ Oracle CDC
- ✅ и другие

## Шаг 1: Скачивание JDBC драйверов (опционально)

Откройте PowerShell и выполните:

```powershell
cd F:\Work\AI\Task05
.\scripts\download-connectors.ps1
```

Скачаются JDBC драйверы для sink-коннекторов:
- PostgreSQL JDBC 42.7.3
- MySQL Connector/J 8.3.0
- SQL Server JDBC 12.6.1

## Шаг 2: Сборка образа Kafka Connect

```bash
docker-compose build kafka-connect
```

## Шаг 3: Запуск инфраструктуры

```bash
docker-compose up -d
```

## Проверка

```bash
# Проверка коннекторов
docker-compose ps

# Логи Kafka Connect
docker-compose logs -f kafka-connect

# Проверка доступности UI
# http://localhost:8001
```
