from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor


TOPIC = "nk_well_stream"
KAFKA_CONN_ID = "kafka_default"
ETL_DAG_ID = "nk_well_incremental_etl_dag"


with DAG(
    dag_id="nk_well_kafka_watcher_dag",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["lab8", "nk_well", "kafka"],
) as dag:
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function="nk_well_callbacks.signal_on_message",
        commit_offset=False,
        poll_timeout=2,
        poll_interval=1,
    )

    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC],
        apply_function_batch="nk_well_callbacks.log_microbatch",
        commit_cadence="end_of_operator",
        max_messages=25_000,
        max_batch_size=100,
        poll_timeout=10,
    )

    trigger_etl = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id=ETL_DAG_ID,
        wait_for_completion=True,
        deferrable=True,
        poke_interval=20,
    )

    wait_for_kafka_stream >> consume_microbatch >> trigger_etl
