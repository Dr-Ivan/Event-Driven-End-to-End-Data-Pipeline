from datetime import datetime
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
# Импортируем официальный Хук
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook

def select_and_process_data():
    # Инициализируем официальный хук
    hook = ClickHouseHook(clickhouse_conn_id='click_test')
    
    # Получаем данные (возвращает список кортежей)
    records = hook.get_records("SELECT id, message FROM default.airflow_official_test")
    
    print(f"Успешно прочитано строк: {len(records)}")
    for row in records:
        print(f"ID: {row[0]}, Текст: {row[1]}")

def insert_pandas_dataframe():
    hook = ClickHouseHook(clickhouse_conn_id='click_test')
    
    # Создаем тестовый DataFrame
    df = pd.DataFrame([
        {'id': 10, 'message': 'Data from Pandas via Hook'},
        {'id': 11, 'message': 'Another row via Hook'}
    ])
    
    # Метод insert_rows принимает имя таблицы и список кортежей/списков данных
    # target_fields описывает порядок колонок
    data_to_insert = df.values.tolist() # [[10, 'Data...'], [11, 'Another...']]
    
    hook.insert_rows(
        table='default.airflow_official_test',
        rows=data_to_insert,
        target_fields=['id', 'message']
    )
    print("DataFrame успешно записан в ClickHouse!")

with DAG(
    dag_id='clickhouse_official_hook_dag',
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=['clickhouse', 'hook', 'official'],
) as dag:

    task_write = PythonOperator(
        task_id='write_via_hook',
        python_callable=insert_pandas_dataframe
    )

    task_read = PythonOperator(
        task_id='read_via_hook',
        python_callable=select_and_process_data
    )

    task_write >> task_read
