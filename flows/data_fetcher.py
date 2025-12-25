"""
Утилита для получения данных с Московской биржи
Может использоваться для предварительной загрузки данных
"""
import requests
import pandas as pd
from datetime import datetime, timedelta
from pathlib import Path
import json


def fetch_moex_data(date: str = None, security: str = None):
    """
    Получение данных о торгах с Московской биржи
    
    Args:
        date: Дата в формате YYYY-MM-DD (по умолчанию вчерашняя)
        security: Код инструмента (например, 'SBER'). Если None - все инструменты
    
    Returns:
        pd.DataFrame: DataFrame с данными о торгах
    """
    if date is None:
        date = (datetime.now() - timedelta(days=1)).strftime("%Y-%m-%d")
    
    # API для получения исторических данных
    base_url = "https://iss.moex.com/iss/history/engines/stock/markets/shares/securities.json"
    
    params = {
        "date": date,
        "limit": 10000
    }
    
    if security:
        params["securities"] = security
    
    try:
        print(f"Запрос данных за {date}...")
        response = requests.get(base_url, params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        
        # Парсинг ответа MOEX API
        if 'history' in data and 'data' in data['history']:
            columns = data['history']['columns']
            rows = data['history']['data']
            
            if rows:
                df = pd.DataFrame(rows, columns=columns)
                print(f"Получено {len(df)} записей")
                return df
            else:
                print(f"Нет данных за {date}")
                return pd.DataFrame()
        else:
            print("Неожиданный формат ответа API")
            return pd.DataFrame()
            
    except Exception as e:
        print(f"Ошибка при получении данных: {e}")
        return pd.DataFrame()


def fetch_multiple_days(start_date: str, end_date: str, output_dir: Path = None):
    """
    Получение данных за несколько дней
    
    Args:
        start_date: Начальная дата (YYYY-MM-DD)
        end_date: Конечная дата (YYYY-MM-DD)
        output_dir: Директория для сохранения файлов
    """
    if output_dir is None:
        output_dir = Path("data")
    else:
        output_dir = Path(output_dir)
    
    output_dir.mkdir(exist_ok=True)
    
    start = datetime.strptime(start_date, "%Y-%m-%d")
    end = datetime.strptime(end_date, "%Y-%m-%d")
    
    current = start
    files_created = []
    
    while current <= end:
        date_str = current.strftime("%Y-%m-%d")
        print(f"\nОбработка даты: {date_str}")
        
        df = fetch_moex_data(date_str)
        
        if not df.empty:
            file_path = output_dir / f"moex_raw_{date_str}.csv"
            df.to_csv(file_path, index=False)
            files_created.append(file_path)
            print(f"Сохранено в {file_path}")
        else:
            print(f"Нет данных за {date_str}")
        
        current += timedelta(days=1)
    
    print(f"\nВсего создано файлов: {len(files_created)}")
    return files_created


def get_available_securities():
    """
    Получение списка доступных инструментов
    
    Returns:
        list: Список кодов инструментов
    """
    url = "https://iss.moex.com/iss/engines/stock/markets/shares/securities.json"
    
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        data = response.json()
        
        if 'securities' in data and 'data' in data['securities']:
            columns = data['securities']['columns']
            rows = data['securities']['data']
            
            df = pd.DataFrame(rows, columns=columns)
            securities = df['SECID'].unique().tolist()
            
            print(f"Найдено {len(securities)} инструментов")
            return securities
        else:
            return []
            
    except Exception as e:
        print(f"Ошибка при получении списка инструментов: {e}")
        return []


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1:
        if sys.argv[1] == "fetch":
            # Получение данных за один день
            date = sys.argv[2] if len(sys.argv) > 2 else None
            df = fetch_moex_data(date)
            if not df.empty:
                output_file = Path("data") / f"moex_raw_{date or datetime.now().strftime('%Y-%m-%d')}.csv"
                output_file.parent.mkdir(exist_ok=True)
                df.to_csv(output_file, index=False)
                print(f"Данные сохранены в {output_file}")
        
        elif sys.argv[1] == "fetch_range":
            # Получение данных за период
            start_date = sys.argv[2]
            end_date = sys.argv[3] if len(sys.argv) > 3 else start_date
            fetch_multiple_days(start_date, end_date)
        
        elif sys.argv[1] == "list":
            # Список инструментов
            securities = get_available_securities()
            print("\nДоступные инструменты:")
            for sec in sorted(securities)[:20]:  # Показываем первые 20
                print(f"  - {sec}")
    else:
        print("Использование:")
        print("  python data_fetcher.py fetch [YYYY-MM-DD]")
        print("  python data_fetcher.py fetch_range START_DATE [END_DATE]")
        print("  python data_fetcher.py list")

