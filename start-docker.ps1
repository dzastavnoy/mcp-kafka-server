@'
$ErrorActionPreference = "Stop"

Write-Host "1/3 Скачивание коннекторов Debezium..." -ForegroundColor Cyan
.\scripts\download-connectors.ps1

Write-Host "2/3 Сборка Docker-образов..." -ForegroundColor Cyan
docker compose build

Write-Host "3/3 Запуск контейнеров..." -ForegroundColor Cyan
docker compose up -d

Write-Host "Готово! Текущий статус сервисов:" -ForegroundColor Green
docker compose ps
'@ | Out-File -FilePath start-docker.ps1 -Encoding utf8
