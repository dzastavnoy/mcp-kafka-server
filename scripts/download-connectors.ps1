# ============================================================
# Скачивание JDBC драйверов для Kafka Connect
# Debezium уже встроен в образ debezium/connect:2.5
# ============================================================

$ErrorActionPreference = "Stop"
$PSScriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$BaseDir = Split-Path -Parent $PSScriptRoot

$JdbcDir = Join-Path $BaseDir "jdbc-libs"

New-Item -ItemType Directory -Force -Path $JdbcDir | Out-Null

Write-Host "=== Downloading PostgreSQL JDBC Driver ===" -ForegroundColor Cyan
Invoke-WebRequest -Uri "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar" `
  -OutFile "$JdbcDir\postgresql-42.7.3.jar"
Write-Host "  OK" -ForegroundColor Green

Write-Host "=== Downloading MySQL JDBC Driver ===" -ForegroundColor Cyan
try {
    Invoke-WebRequest -Uri "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.3.0/mysql-connector-j-8.3.0.jar" `
      -OutFile "$JdbcDir\mysql-connector-j-8.3.0.jar"
    Write-Host "  OK" -ForegroundColor Green
} catch {
    Write-Host "  Warning: Failed to download MySQL JDBC driver (optional)" -ForegroundColor Yellow
}

Write-Host "=== Downloading SQL Server JDBC Driver ===" -ForegroundColor Cyan
try {
    Invoke-WebRequest -Uri "https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.6.1.jre11/mssql-jdbc-12.6.1.jre11.jar" `
      -OutFile "$JdbcDir\mssql-jdbc-12.6.1.jre11.jar"
    Write-Host "  OK" -ForegroundColor Green
} catch {
    Write-Host "  Warning: Failed to download SQL Server JDBC driver (optional)" -ForegroundColor Yellow
}

Write-Host ""
Write-Host "=== Done ===" -ForegroundColor Green
Write-Host "JDBC libs: $JdbcDir"
Get-ChildItem $JdbcDir | Format-Table Name, Length -AutoSize
Write-Host ""
Write-Host "Now run: docker-compose build kafka-connect" -ForegroundColor Yellow
