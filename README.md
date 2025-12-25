# Аналитика торговых данных Московской биржи

Проект по обработке больших данных для анализа торговых данных Московской биржи с использованием современных технологий Big Data.

## Описание проекта

Система реализует полный цикл работы с данными:
- **Сбор данных** - получение данных о торгах через API Московской биржи
- **Оркестрация** - управление ETL-процессом через Prefect 2.x
- **Распределенная обработка** - параллельная обработка данных с использованием Dask
- **Хранение** - двухуровневое хранение (сырые данные и аналитическое хранилище)
- **Визуализация** - интерактивные дашборды в Jupyter Notebook

## Архитектура системы

```
Источник данных (API Московской биржи)
    ↓
Prefect Flow (ETL, планировщик)
    ↓
Хранилище сырых данных (PostgreSQL - moex_raw)
    ↓
Dask-пайплайн (агрегация, вычисления, очистка)
    ↓
Хранилище аналитики (PostgreSQL - moex_dwh)
    ↓
Визуализация (Jupyter Notebook)
```

## Технологический стек

- **Prefect 2.x** - оркестрация и управление ETL-процессами
- **Dask** - распределенная обработка больших данных
- **PostgreSQL** - хранение данных (сырые данные и DWH)
- **Jupyter Notebook** - визуализация и анализ данных
- **Docker & Docker Compose** - контейнеризация инфраструктуры

## Структура проекта

```
bigdata_project/
├── data/                  # Исходные данные (CSV файлы)
├── flows/                 # Prefect Flow scripts
│   └── etl_flow.py       # Главный ETL flow
├── dask_jobs/            # Обработка с Dask
│   └── dask_transform.py  # Трансформация данных
├── dashboards/           # Визуализация
│   └── moex_analytics.ipynb  # Jupyter notebook с визуализациями
├── docker-compose.yml    # Конфигурация Docker Compose
├── requirements.txt      # Python зависимости
└── README.md            # Документация
```

## Быстрый старт

### Предварительные требования

- Docker и Docker Compose установлены
- Порты 4200, 5432, 5433, 8786, 8787, 8888 свободны

### Запуск проекта

1. **Клонируйте репозиторий и перейдите в директорию проекта:**
   ```bash
   cd bigdata_project
   ```

2. **Запустите инфраструктуру:**
   ```bash
   docker-compose up -d
   ```

3. **Дождитесь запуска всех сервисов** (проверьте статус):
   ```bash
   docker-compose ps
   ```

4. **Запустите ETL процесс через Prefect:**

   Подключитесь к контейнеру Prefect:
   ```bash
   docker exec -it prefect_server bash
   ```

   В контейнере выполните:
   ```bash
   cd /app/flows
   python etl_flow.py
   ```

   Или используйте Prefect CLI:
   ```bash
   prefect deployment build flows/etl_flow.py:moex_etl_flow -n moex-etl-deployment
   prefect deployment apply moex_etl_flow-deployment.yaml
   prefect deployment run moex-etl-flow/moex-etl-deployment
   ```

5. **Откройте Jupyter Notebook для визуализации:**
   - Откройте браузер: http://localhost:8888
   - Токен: `moex2024`
   - Откройте файл `dashboards/moex_analytics.ipynb`

6. **Доступ к Prefect UI:**
   - Откройте браузер: http://localhost:4200

## Описание компонентов

### 1. Prefect Flow (ETL процесс)

**Файл:** `flows/etl_flow.py`

Реализует три основные задачи:

- **Extract** (`extract_moex_data`) - извлечение данных с API Московской биржи
- **Transform** (`transform_with_dask`) - трансформация данных с использованием Dask
- **Load** (`load_raw_to_db`, `load_to_dwh`) - загрузка данных в хранилища

**Особенности:**
- Автоматические повторы при ошибках
- Логирование всех этапов
- Обработка ошибок и fallback на тестовые данные

### 2. Dask обработка

**Файл:** `dask_jobs/dask_transform.py`

Выполняет параллельную обработку данных:

- Агрегация данных по инструментам и датам
- Вычисление метрик:
  - Дневная доходность (daily return)
  - Волатильность (volatility)
  - Средние цены
  - Объемно-взвешенная цена (VWAP)
- Очистка и валидация данных

**Преимущества Dask:**
- Обработка файлов больше памяти
- Параллельные вычисления на нескольких ядрах
- Ленивые вычисления для оптимизации

### 3. Хранилища данных

**PostgreSQL (moex_raw)** - хранилище сырых данных:
- Таблица: `moex_raw_data`
- Хранит исходные данные без обработки
- Используется для аудита и повторной обработки

**PostgreSQL (moex_dwh)** - аналитическое хранилище:
- Таблица: `moex_analytics`
- Хранит обработанные и агрегированные данные
- Оптимизировано для аналитических запросов

### 4. Визуализация

**Файл:** `dashboards/moex_analytics.ipynb`

Jupyter Notebook с интерактивными визуализациями:

1. Анализ доходности по инструментам
2. Динамика доходности во времени
3. Анализ волатильности
4. Объемы торгов
5. Корреляция между метриками
6. Интерактивные графики (Plotly)

## Метрики и показатели

Система вычисляет следующие метрики:

- **daily_return** - дневная доходность (%)
- **volatility** - волатильность (размах цены относительно средней, %)
- **avg_price** - средняя цена за день
- **total_volume** - общий объем торгов
- **total_value** - общая стоимость торгов
- **price_range** - размах цен (high - low)
- **volume_weighted_price** - объемно-взвешенная цена

## Мониторинг и управление

### Prefect UI

Доступен по адресу: http://localhost:4200

Возможности:
- Просмотр истории выполнения flows
- Мониторинг задач в реальном времени
- Управление расписанием выполнения
- Просмотр логов

### Dask Dashboard

Доступен по адресу: http://localhost:8787

Возможности:
- Мониторинг выполнения задач
- Визуализация графа вычислений
- Статистика использования ресурсов

## Настройка и конфигурация

### Переменные окружения

Можно настроить через `.env` файл или изменить в `docker-compose.yml`:

- `POSTGRES_PASSWORD` - пароль PostgreSQL
- `PREFECT_API_URL` - URL Prefect API
- `JUPYTER_TOKEN` - токен для Jupyter

### Расписание выполнения

Для автоматического запуска ETL процесса можно создать Prefect Deployment:

```python
from prefect import serve
from flows.etl_flow import moex_etl_flow

if __name__ == "__main__":
    moex_etl_flow.serve(name="moex-etl-scheduled")
```

## Остановка проекта

```bash
docker-compose down
```

Для удаления всех данных (включая volumes):

```bash
docker-compose down -v
```

## Решение проблем

### Проблема: Контейнеры не запускаются

**Решение:** Проверьте, что порты свободны:
```bash
netstat -an | findstr "4200 5432 5433 8786 8787 8888"
```

### Проблема: Ошибка подключения к БД

**Решение:** Дождитесь полного запуска PostgreSQL:
```bash
docker-compose logs postgres_raw
docker-compose logs postgres_dwh
```

### Проблема: Prefect Flow не запускается

**Решение:** Проверьте логи:
```bash
docker-compose logs prefect-server
docker-compose logs prefect-worker
```

## Разработка

### Локальная разработка без Docker

1. Установите зависимости:
   ```bash
   pip install -r requirements.txt
   ```

2. Запустите PostgreSQL локально или используйте Docker только для БД

3. Измените URL подключений в `flows/etl_flow.py`:
   ```python
   RAW_DB_URL = "postgresql://postgres:postgres@localhost:5432/moex_raw"
   DWH_DB_URL = "postgresql://postgres:postgres@localhost:5433/moex_dwh"
   ```

## Лицензия

Проект создан в образовательных целях.

## Авторы

Команда проекта по Big Data

## Контакты

Для вопросов и предложений создайте issue в репозитории проекта.

