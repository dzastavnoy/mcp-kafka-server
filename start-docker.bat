@'
@echo off
chcp 65001 > nul
echo 1/3 Скачивание коннекторов Debezium...
powershell -ExecutionPolicy Bypass -File .\scripts\download-connectors.ps1 || exit /b 1

echo 2/3 Сборка Docker-образов...
docker compose build || exit /b 1

echo 3/3 Запуск контейнеров...
docker compose up -d || exit /b 1

echo Готово!
docker compose ps
pause
'@ | Out-File -FilePath start-docker.bat -Encoding utf8
