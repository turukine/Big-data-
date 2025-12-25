"""
Dask обработка данных Московской биржи
Выполняет параллельную обработку больших объемов данных
"""
import dask.dataframe as dd
import pandas as pd
import numpy as np
from pathlib import Path
import os


def process_moex_data(raw_file: str, output_dir: str = None) -> str:
    """
    Обработка данных Московской биржи с использованием Dask
    
    Выполняет:
    - Агрегацию данных по инструментам и датам
    - Вычисление метрик (доходность, волатильность, средние цены)
    - Очистку и валидацию данных
    
    Args:
        raw_file: Путь к файлу с сырыми данными
        output_dir: Директория для сохранения результата
    
    Returns:
        str: Путь к файлу с обработанными данными
    """
    print(f"Начало обработки данных с Dask из файла: {raw_file}")
    
    if output_dir is None:
        output_dir = Path(raw_file).parent
    else:
        output_dir = Path(output_dir)
        os.makedirs(output_dir, exist_ok=True)
    
    # Чтение данных с Dask (может обрабатывать большие файлы по частям)
    # Для небольших файлов используем pandas, для больших - dask
    file_size = os.path.getsize(raw_file) / (1024 * 1024)  # размер в MB
    
    if file_size > 100:  # Если файл больше 100MB, используем Dask
        print(f"Файл большой ({file_size:.2f} MB), используем Dask DataFrame")
        ddf = dd.read_csv(raw_file, assume_missing=True)
    else:
        print(f"Файл небольшой ({file_size:.2f} MB), используем Pandas")
        df = pd.read_csv(raw_file)
        ddf = dd.from_pandas(df, npartitions=4)  # Разбиваем на 4 партиции для параллельной обработки
    
    print(f"Данные загружены, количество партиций: {ddf.npartitions}")
    
    # Преобразование типов данных
    print("Преобразование типов данных...")
    ddf['TRADEDATE'] = dd.to_datetime(ddf['TRADEDATE'])
    
    # Вычисление метрик с использованием Dask
    print("Вычисление метрик...")
    
    # Группировка по дате и инструменту для агрегации
    grouped = ddf.groupby(['TRADEDATE', 'SECID'])
    
    # Вычисление агрегированных метрик
    analytics = grouped.agg({
        'OPEN': ['first', 'mean'],
        'CLOSE': ['last', 'mean'],
        'LOW': 'min',
        'HIGH': 'max',
        'VOLUME': 'sum',
        'VALUE': 'sum',
        'NUMTRADES': 'sum'
    }).compute()
    
    # Упрощение мультииндекса колонок
    analytics.columns = ['open_first', 'open_mean', 'close_last', 'close_mean', 
                        'low_min', 'high_max', 'volume_sum', 'value_sum', 'numtrades_sum']
    
    # Вычисление производных метрик
    print("Вычисление производных метрик...")
    
    # Дневная доходность (daily return)
    analytics['daily_return'] = (
        (analytics['close_last'] - analytics['open_first']) / analytics['open_first'] * 100
    )
    
    # Волатильность (размах цены относительно средней)
    analytics['price_range'] = analytics['high_max'] - analytics['low_min']
    analytics['avg_price'] = (analytics['open_mean'] + analytics['close_mean']) / 2
    analytics['volatility'] = (
        analytics['price_range'] / analytics['avg_price'] * 100
    )
    
    # Объемно-взвешенная цена (VWAP approximation)
    # VWAP ≈ сумма(цена * объем) / сумма(объем)
    # Используем среднюю цену как приближение
    analytics['volume_weighted_price'] = analytics['avg_price']
    
    # Переименование колонок для финального результата
    result = analytics.reset_index()
    result = result.rename(columns={
        'TRADEDATE': 'tradedate',
        'SECID': 'secid',
        'volume_sum': 'total_volume',
        'value_sum': 'total_value'
    })
    
    # Выбор финальных колонок
    final_columns = [
        'tradedate', 'secid', 'daily_return', 'volatility', 
        'avg_price', 'total_volume', 'total_value', 
        'price_range', 'volume_weighted_price'
    ]
    
    result = result[final_columns]
    
    # Обработка NaN значений
    result = result.fillna(0)
    
    # Сохранение результата
    output_file = output_dir / f"moex_processed_{result['tradedate'].iloc[0].strftime('%Y-%m-%d')}.csv"
    result.to_csv(output_file, index=False)
    
    print(f"Обработка завершена!")
    print(f"Исходных записей: {len(ddf)}")
    print(f"Обработанных записей: {len(result)}")
    print(f"Результат сохранен в: {output_file}")
    
    return str(output_file)


def process_multiple_days(raw_files: list, output_dir: str = None) -> str:
    """
    Обработка данных за несколько дней с использованием Dask
    
    Args:
        raw_files: Список путей к файлам с сырыми данными
        output_dir: Директория для сохранения результата
    
    Returns:
        str: Путь к файлу с объединенными обработанными данными
    """
    print(f"Обработка данных за {len(raw_files)} дней")
    
    processed_files = []
    
    for raw_file in raw_files:
        processed_file = process_moex_data(raw_file, output_dir)
        processed_files.append(processed_file)
    
    # Объединение всех обработанных файлов
    print("Объединение обработанных данных...")
    
    dfs = []
    for pf in processed_files:
        df = pd.read_csv(pf)
        dfs.append(df)
    
    combined = pd.concat(dfs, ignore_index=True)
    
    # Сохранение объединенного результата
    if output_dir is None:
        output_dir = Path(processed_files[0]).parent
    else:
        output_dir = Path(output_dir)
    
    output_file = output_dir / "moex_processed_combined.csv"
    combined.to_csv(output_file, index=False)
    
    print(f"Объединенный результат сохранен в: {output_file}")
    
    return str(output_file)


if __name__ == "__main__":
    # Тестирование локально
    import sys
    
    if len(sys.argv) > 1:
        raw_file = sys.argv[1]
        result = process_moex_data(raw_file)
        print(f"Обработка завершена: {result}")
    else:
        print("Использование: python dask_transform.py <путь_к_сырому_файлу>")

