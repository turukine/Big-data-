@echo off
chcp 65001 >nul
REM Скрипт для просмотра результатов работы проекта

echo ================================================
echo Просмотр результатов работы проекта
echo ================================================
echo.

:menu
echo Выберите что посмотреть:
echo.
echo [1] Данные в Raw БД (moex_raw_data)
echo [2] Данные в DWH БД (moex_analytics)
echo [3] Статистика по базам данных
echo [4] Файлы данных (CSV)
echo [5] Логи Prefect Server
echo [6] Логи Prefect Worker
echo [7] Логи Dask Scheduler
echo [8] Открыть все веб-интерфейсы
echo [9] Выход
echo.
set /p choice="Ваш выбор (1-9): "

if "%choice%"=="1" goto view_raw_db
if "%choice%"=="2" goto view_dwh_db
if "%choice%"=="3" goto view_stats
if "%choice%"=="4" goto view_files
if "%choice%"=="5" goto view_prefect_logs
if "%choice%"=="6" goto view_worker_logs
if "%choice%"=="7" goto view_dask_logs
if "%choice%"=="8" goto open_web
if "%choice%"=="9" goto end
goto menu

:view_raw_db
echo.
echo ================================================
echo Данные в Raw БД (первые 10 записей)
echo ================================================
docker exec postgres_raw psql -U postgres -d moex_raw -c "SELECT * FROM moex_raw_data LIMIT 10;"
echo.
echo Всего записей:
docker exec postgres_raw psql -U postgres -d moex_raw -c "SELECT COUNT(*) as total_records FROM moex_raw_data;"
echo.
pause
goto menu

:view_dwh_db
echo.
echo ================================================
echo Данные в DWH БД (первые 10 записей)
echo ================================================
docker exec postgres_dwh psql -U postgres -d moex_dwh -c "SELECT * FROM moex_analytics LIMIT 10;"
echo.
echo Всего записей:
docker exec postgres_dwh psql -U postgres -d moex_dwh -c "SELECT COUNT(*) as total_records FROM moex_analytics;"
echo.
pause
goto menu

:view_stats
echo.
echo ================================================
echo Статистика по базам данных
echo ================================================
echo.
echo --- Raw БД ---
docker exec postgres_raw psql -U postgres -d moex_raw -c "SELECT COUNT(*) as total, MIN(tradedate) as first_date, MAX(tradedate) as last_date FROM moex_raw_data;"
echo.
echo --- DWH БД ---
docker exec postgres_dwh psql -U postgres -d moex_dwh -c "SELECT COUNT(*) as total, MIN(tradedate) as first_date, MAX(tradedate) as last_date FROM moex_analytics;"
echo.
echo --- Топ инструментов по объему (DWH) ---
docker exec postgres_dwh psql -U postgres -d moex_dwh -c "SELECT secid, SUM(total_volume) as total_vol, AVG(daily_return) as avg_return FROM moex_analytics GROUP BY secid ORDER BY total_vol DESC LIMIT 10;"
echo.
pause
goto menu

:view_files
echo.
echo ================================================
echo Файлы данных
echo ================================================
echo.
echo Файлы в локальной папке data/:
if exist "data\*.csv" (
    dir /b data\*.csv
    echo.
    echo Размер файлов:
    for %%f in (data\*.csv) do echo %%~zf bytes - %%~nxf
) else (
    echo Файлы не найдены в локальной папке data/
)
echo.
echo Файлы в контейнере prefect_server:
docker exec prefect_server ls -lh /app/data/*.csv 2>nul || echo Файлы не найдены в контейнере
echo.
pause
goto menu

:view_prefect_logs
echo.
echo ================================================
echo Логи Prefect Server (последние 50 строк)
echo ================================================
docker logs --tail 50 prefect_server
echo.
pause
goto menu

:view_worker_logs
echo.
echo ================================================
echo Логи Prefect Worker (последние 50 строк)
echo ================================================
docker logs --tail 50 prefect_worker
echo.
pause
goto menu

:view_dask_logs
echo.
echo ================================================
echo Логи Dask Scheduler (последние 50 строк)
echo ================================================
docker logs --tail 50 dask_scheduler
echo.
pause
goto menu

:open_web
echo.
echo Открываю веб-интерфейсы в браузере...
start http://localhost:4200
timeout /t 2 >nul
start http://localhost:8787
timeout /t 2 >nul
start http://localhost:8888
echo.
echo Открыты:
echo   - Prefect UI: http://localhost:4200
echo   - Dask Dashboard: http://localhost:8787
echo   - Jupyter Notebook: http://localhost:8888 (токен: moex2024)
echo.
pause
goto menu

:end
echo.
echo До свидания!
timeout /t 2 >nul
exit

