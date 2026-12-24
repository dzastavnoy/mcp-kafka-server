#!/bin/bash
# ============================================================
# Скачивание Debezium и JDBC драйверов для Kafka Connect
# Запустить один раз перед docker-compose up
# ============================================================

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BASE_DIR="$(dirname "$SCRIPT_DIR")"

DEBEZIUM_DIR="$BASE_DIR/debezium-libs"
JDBC_DIR="$BASE_DIR/jdbc-libs"

mkdir -p "$DEBEZIUM_DIR" "$JDBC_DIR"

echo "=== Downloading Debezium PostgreSQL Connector ==="
wget -q -O "$DEBEZIUM_DIR/debezium-connector-postgresql-2.5.0.Final-plugin.tar.gz" \
  "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgresql/2.5.0.Final/debezium-connector-postgresql-2.5.0.Final-plugin.tar.gz" \
  || { echo "Failed to download Debezium PostgreSQL. Check internet connection."; exit 1; }

echo "=== Downloading Debezium MySQL Connector ==="
wget -q -O "$DEBEZIUM_DIR/debezium-connector-mysql-2.5.0.Final-plugin.tar.gz" \
  "https://repo1.maven.org/maven2/io/debezium/debezium-connector-mysql/2.5.0.Final/debezium-connector-mysql-2.5.0.Final-plugin.tar.gz" \
  || echo "Warning: Failed to download Debezium MySQL (optional)"

echo "=== Downloading PostgreSQL JDBC Driver ==="
wget -q -O "$JDBC_DIR/postgresql-42.7.3.jar" \
  "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar" \
  || { echo "Failed to download PostgreSQL JDBC driver."; exit 1; }

echo "=== Downloading MySQL JDBC Driver ==="
wget -q -O "$JDBC_DIR/mysql-connector-j-8.3.0.jar" \
  "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.3.0/mysql-connector-j-8.3.0.jar" \
  || echo "Warning: Failed to download MySQL JDBC driver (optional)"

echo "=== Downloading SQL Server JDBC Driver ==="
wget -q -O "$JDBC_DIR/mssql-jdbc-12.6.1.jre11.jar" \
  "https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.6.1.jre11/mssql-jdbc-12.6.1.jre11.jar" \
  || echo "Warning: Failed to download SQL Server JDBC driver (optional)"

echo ""
echo "=== Done ==="
echo "Debezium libs: $DEBEZIUM_DIR"
ls -la "$DEBEZIUM_DIR"
echo ""
echo "JDBC libs: $JDBC_DIR"
ls -la "$JDBC_DIR"
echo ""
echo "Now run: docker-compose build kafka-connect"
