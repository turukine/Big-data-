#!/bin/bash
# Скрипт для запуска ETL процесса

echo "Запуск ETL процесса для данных Московской биржи"
echo "================================================"

# Проверка запущенных контейнеров
echo "Проверка контейнеров..."
docker-compose ps

# Запуск ETL через Prefect
echo ""
echo "Запуск ETL flow..."
docker exec -it prefect_server python /app/flows/etl_flow.py

echo ""
echo "ETL процесс завершен!"
echo "Проверьте результаты в Prefect UI: http://localhost:4200"
echo "Или откройте Jupyter Notebook: http://localhost:8888 (токен: moex2024)"

