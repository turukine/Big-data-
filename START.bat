@echo off
chcp 65001 >nul
echo ================================================
echo Запуск проекта аналитики данных Московской биржи
echo ================================================
echo.

REM Проверка Docker
where docker >nul 2>&1
if %ERRORLEVEL% NEQ 0 (
    echo ОШИБКА: Docker не установлен или не найден в PATH
    echo Установите Docker Desktop: https://www.docker.com/products/docker-desktop
    pause
    exit /b 1
)

echo [1/3] Проверка Docker...
docker --version
echo.

REM Переход в директорию проекта
cd /d "%~dp0"

REM Проверка docker-compose.yml
if not exist "docker-compose.yml" (
    echo ОШИБКА: Файл docker-compose.yml не найден!
    pause
    exit /b 1
)

echo [2/3] Запуск Docker Compose...
echo Это может занять несколько минут при первом запуске...
echo.

REM Попробуем docker compose (новая версия) или docker-compose (старая)
docker compose up -d 2>nul
if %ERRORLEVEL% NEQ 0 (
    echo Пробуем docker-compose...
    docker-compose up -d
    if %ERRORLEVEL% NEQ 0 (
        echo ОШИБКА: Не удалось запустить docker compose
        pause
        exit /b 1
    )
)

echo.
echo [3/3] Ожидание запуска сервисов...
timeout /t 10 /nobreak >nul

echo.
echo ================================================
echo Сервисы запущены!
echo ================================================
echo.
echo Доступные сервисы:
echo   - Prefect UI:      http://localhost:4200
echo   - Jupyter Notebook: http://localhost:8888 (токен: moex2024)
echo   - Dask Dashboard:   http://localhost:8787
echo.
echo Для запуска ETL процесса выполните:
echo   docker exec -it prefect_server python /app/flows/etl_flow.py
echo.
echo Или запустите: run_etl.bat
echo.
pause

