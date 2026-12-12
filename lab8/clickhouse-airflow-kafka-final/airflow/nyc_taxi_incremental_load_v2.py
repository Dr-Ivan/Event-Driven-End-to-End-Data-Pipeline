import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.python import PythonOperator

CLICKHOUSE_CONN_ID = "click_test"


def on_failure_alert(context):
    """Вызывается один раз, когда у таска исчерпаны все retries."""
    ti = context["task_instance"]
    logging.error(
        f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' "
        f"окончательно упал (run_id={context['run_id']})."
    )
    # В реальном проекте здесь был бы вызов send_email() или вебхука в Telegram/Slack

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}

with DAG(
    dag_id="nyc_taxi_incremental_load_v2",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "nyc_taxi", "lab6"],
) as dag:

    # --- 1. Сенсор: ждём, пока в raw появятся данные новее уже обработанных ---
    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM nyc_taxi_raw.yellow_tripdata
            WHERE record_inserted_at > (
                SELECT max(raw_record_inserted_at)
                FROM nyc_taxi.yellow_tripdata
            )
        """,
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 10,
        soft_fail=True,
        do_xcom_push=True # Включено по умолчанию, но можно указать явно
    )

    # --- 2. Загрузка валидных и ошибочных данных, объединённая в TaskGroup ---
    @task_group(group_id="load_group")
    def load_group():

        # Таска-оператор, которая вычисляет верхнюю границу инкремента и пушит в XCom
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                SELECT max(record_inserted_at) as max_raw_inserted_at
                FROM nyc_taxi_raw.yellow_tripdata
                WHERE record_inserted_at > (
                    SELECT max(raw_record_inserted_at)
                    FROM nyc_taxi.yellow_tripdata
                )
            """,
            do_xcom_push=True
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            
            ti = kwargs['ti']

            # Извлекаем значение из XCom (SQLExecuteQueryOperator возвращает список списков/кортежей)
            xcom_result = ti.xcom_pull(task_ids='load_group.get_max_raw_inserted_at')
            
            # Парсим значение (обрабатываем возможные форматы вывода оператора)
            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                max_raw_time_raw = xcom_result

            # Конвертируем в datetime, если пришла строка
            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.strptime(max_raw_time_raw, '%Y-%m-%d %H:%M:%S')
            else:
                max_raw_time = max_raw_time_raw
                
            max_target_time = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM nyc_taxi.yellow_tripdata"
            )[0]

            rows_before = hook.get_first("SELECT count() FROM nyc_taxi.yellow_tripdata")[0]

            param1 = max_target_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            param2 = max_raw_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

            insert_sql = f"""
                INSERT INTO nyc_taxi.yellow_tripdata
                (
                    VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
                    trip_distance, pickup_longitude, pickup_latitude, RatecodeID,
                    store_and_fwd_flag, dropoff_longitude, dropoff_latitude, payment_type,
                    fare_amount, extra, mta_tax, tip_amount, tolls_amount,
                    improvement_surcharge, total_amount, raw_record_inserted_at
                )
                SELECT
                    VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
                    trip_distance, pickup_longitude, pickup_latitude, RatecodeID,
                    store_and_fwd_flag, dropoff_longitude, dropoff_latitude, payment_type,
                    fare_amount, extra, mta_tax, tip_amount, tolls_amount,
                    improvement_surcharge, total_amount, '{param2}' as raw_record_inserted_at
                FROM nyc_taxi_raw.yellow_tripdata_valid_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)

            rows_after = hook.get_first("SELECT count() FROM nyc_taxi.yellow_tripdata")[0]
            inserted_rows = rows_after - rows_before
            logging.info(f"Вставлено валидных записей: {inserted_rows}")
            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            
            ti = kwargs['ti']
            
            # Извлекаем значение из XCom (SQLExecuteQueryOperator возвращает список списков/кортежей)
            xcom_result = ti.xcom_pull(task_ids='load_group.get_max_raw_inserted_at')
            
            # Парсим значение (обрабатываем возможные форматы вывода оператора)
            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                max_raw_time_raw = xcom_result

            # Конвертируем в datetime, если пришла строка
            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.strptime(max_raw_time_raw, '%Y-%m-%d %H:%M:%S')
            else:
                max_raw_time = max_raw_time_raw
                
            max_target_time = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM nyc_taxi_raw.yellow_tripdata_errors"
            )[0]
            max_target_time = max_target_time or datetime(1970, 1, 1)

            rows_before = hook.get_first(
                "SELECT count() FROM nyc_taxi_raw.yellow_tripdata_errors"
            )[0]

            param1 = max_target_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            param2 = max_raw_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

            insert_sql = f"""
                INSERT INTO nyc_taxi_raw.yellow_tripdata_errors
                (
                    VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
                    trip_distance, pickup_longitude, pickup_latitude, RatecodeID,
                    store_and_fwd_flag, dropoff_longitude, dropoff_latitude, payment_type,
                    fare_amount, extra, mta_tax, tip_amount, tolls_amount,
                    improvement_surcharge, total_amount, raw_record_inserted_at, error_reason
                )
                SELECT
                    VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
                    trip_distance, pickup_longitude, pickup_latitude, RatecodeID,
                    store_and_fwd_flag, dropoff_longitude, dropoff_latitude, payment_type,
                    fare_amount, extra, mta_tax, tip_amount, tolls_amount,
                    improvement_surcharge, total_amount, '{param2}' as raw_record_inserted_at, error_reason
                FROM nyc_taxi_raw.yellow_tripdata_errors_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)

            rows_after = hook.get_first(
                "SELECT count() FROM nyc_taxi_raw.yellow_tripdata_errors"
            )[0]
            inserted_errors = rows_after - rows_before
            logging.info(f"Вставлено ошибочных записей: {inserted_errors}")
            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()
        
        get_max_raw_inserted_at >> valid
        get_max_raw_inserted_at >> errors
        
        return {"valid": valid, "errors": errors, "max_raw_inserted_at": get_max_raw_inserted_at}

    # --- 3. Проверка итогов через XCom ---
    @task(task_id="check_results")
    def get_check_results(valid_rows: int, error_rows: int) -> dict:
        summary = {"inserted_rows": valid_rows, "inserted_errors": error_rows}
        logging.info(f"Итог загрузки: {summary}")
        return summary

    # --- 4. Уведомление ---
    @task(task_id="notify")
    def do_notify(summary: dict):
        if summary["inserted_rows"] == 0 and summary["inserted_errors"] == 0:
            logging.warning("За этот запуск новых данных не было (inserted=0). Это нормально при повторном запуске.")
        else:
            logging.info(f"Загрузка завершена успешно: {summary}")

    # 1. Объявляем таски и передаем XCom-данные
    load_result = load_group()
    check_task = get_check_results(load_result["valid"], load_result["errors"])
    notify_task = do_notify(check_task)

    # 2. Явно прописываем всю цепочку
    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["valid"] >> check_task >> notify_task
    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["errors"] >> check_task >> notify_task
    
