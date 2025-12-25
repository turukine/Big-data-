@echo off
chcp 65001 >nul
REM Скрипт для запуска ETL процесса (Windows)

echo ================================================
echo Запуск ETL процесса для данных Московской биржи
echo ================================================
echo.

REM Проверка запущенных контейнеров
echo [1/2] Проверка контейнеров...
docker compose ps 2>nul
if %ERRORLEVEL% NEQ 0 (
    docker-compose ps
)

REM Проверка что контейнер запущен
docker ps --filter "name=prefect_server" --format "{{.Names}}" | findstr prefect_server >nul
if %ERRORLEVEL% NEQ 0 (
    echo.
    echo ОШИБКА: Контейнер prefect_server не запущен!
    echo Сначала запустите: START.bat
    pause
    exit /b 1
)

REM Запуск ETL через Prefect
echo.
echo [2/2] Запуск ETL flow...
echo Это может занять несколько минут...
echo.
docker exec prefect_server python /app/flows/etl_flow.py
set ETL_EXIT_CODE=%ERRORLEVEL%

REM Проверка результата
if %ETL_EXIT_CODE% EQU 0 (
    echo.
    echo ================================================
    echo ETL процесс завершен успешно!
    echo ================================================
    echo.
    echo Проверьте результаты:
    echo   - Prefect UI:      http://localhost:4200
    echo   - Jupyter Notebook: http://localhost:8888 (токен: moex2024)
    echo   - Dask Dashboard:   http://localhost:8787
    exit /b 0
) else (
    echo.
    echo ОШИБКА при выполнении ETL процесса!
    echo Проверьте логи: docker logs prefect_server
    exit /b 1
)

echo.
pause

