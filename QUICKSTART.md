# Быстрый старт

## Шаг 1: Запуск инфраструктуры

```bash
cd bigdata_project
docker-compose up -d
```

Дождитесь запуска всех сервисов (около 1-2 минут).

Проверьте статус:
```bash
docker-compose ps
```

Все сервисы должны быть в состоянии "Up" или "healthy".

## Шаг 2: Запуск ETL процесса

### Вариант 1: Через скрипт (Linux/Mac)
```bash
chmod +x run_etl.sh
./run_etl.sh
```

### Вариант 2: Через скрипт (Windows)
```cmd
run_etl.bat
```

### Вариант 3: Вручную
```bash
docker exec -it prefect_server python /app/flows/etl_flow.py
```

## Шаг 3: Просмотр результатов

### Prefect UI
Откройте браузер: http://localhost:4200

Здесь вы увидите:
- Историю выполнения flows
- Статус задач
- Логи выполнения

### Jupyter Notebook
Откройте браузер: http://localhost:8888

Токен: `moex2024`

Откройте файл: `work/moex_analytics.ipynb`

Запустите все ячейки для визуализации данных.

### Dask Dashboard
Откройте браузер: http://localhost:8787

Мониторинг выполнения Dask задач.

## Шаг 4: Проверка данных в БД

```bash
# Подключение к Raw БД
docker exec -it postgres_raw psql -U postgres -d moex_raw -c "SELECT COUNT(*) FROM moex_raw_data;"

# Подключение к DWH БД
docker exec -it postgres_dwh psql -U postgres -d moex_dwh -c "SELECT COUNT(*) FROM moex_analytics;"
```

## Остановка проекта

```bash
docker-compose down
```

Для полной очистки (включая данные):
```bash
docker-compose down -v
```

## Решение проблем

### Контейнеры не запускаются
1. Проверьте, что порты свободны: 4200, 5432, 5433, 8786, 8787, 8888
2. Проверьте логи: `docker-compose logs`

### Ошибка подключения к БД
Дождитесь полного запуска PostgreSQL (проверьте healthcheck в docker-compose.yml)

### Prefect Flow не запускается
Проверьте логи: `docker-compose logs prefect-server`

### Нет данных в визуализации
Убедитесь, что ETL процесс завершился успешно. Проверьте Prefect UI.

## Следующие шаги

1. Изучите код в `flows/etl_flow.py` для понимания ETL процесса
2. Изучите `dask_jobs/dask_transform.py` для понимания обработки данных
3. Экспериментируйте с визуализациями в Jupyter Notebook
4. Настройте расписание выполнения через Prefect Deployments

