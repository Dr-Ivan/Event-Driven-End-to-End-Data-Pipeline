from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

# Определение аргументов по умолчанию
default_args = {
    'owner': 'admin1',
    'retries': 1
}

# Создание объекта DAG
dag = DAG(
    dag_id='hello_world',
    description='Our first "Hello World" DAG!',
    default_args=default_args,
    start_date=datetime(2026, 10, 26),
    schedule_interval='@daily',
    tags=['beginner', 'bash', 'hello world']
)

# Задача: вывод сообщения
task = BashOperator(
    task_id='hello_world_task',
    bash_command='echo "Hello World from Bash!"',
    dag=dag
)
