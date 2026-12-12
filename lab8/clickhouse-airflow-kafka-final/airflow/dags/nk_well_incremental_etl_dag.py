import logging
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from airflow.decorators import dag, task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


CONN_ID = "click_test"
LOGGER = logging.getLogger("airflow.task")

WATERMARK_SQL = """
WITH
    toDateTime64(0, 3, 'Europe/Moscow') AS epoch,
    (
        SELECT coalesce(maxOrNull(inserted_at_end), toDateTime64(0, 3, 'Europe/Moscow'))
        FROM storage.nk_well_etl_batches
        WHERE state = 'completed'
    ) AS last_completed,
    greatest(epoch, last_completed - INTERVAL 30 SECOND) AS window_start
SELECT
    toString(window_start),
    toString(maxOrNull(record_inserted_at))
FROM staging.nk_well_raw
WHERE record_inserted_at > window_start
  AND record_inserted_at <= now64(3, 'Europe/Moscow') - INTERVAL 2 SECOND
"""

OPEN_BATCH_SQL = """
SELECT DISTINCT
    toString(batch_id), toString(inserted_at_start),
    toString(inserted_at_end), expected_rows
FROM storage.nk_well_etl_batches
WHERE state = 'opened'
  AND batch_id NOT IN (
      SELECT batch_id FROM storage.nk_well_etl_batches WHERE state = 'completed'
  )
LIMIT 2
"""

COMPLETED_COUNT_SQL = """
SELECT maxOrNull(expected_rows)
FROM storage.nk_well_etl_batches
WHERE batch_id = toUUID(%(batch_id)s) AND state = 'completed'
"""

WRITE_STATE_SQL = """
INSERT INTO storage.nk_well_etl_batches
    (batch_id, inserted_at_start, inserted_at_end, expected_rows, state)
SELECT
    toUUID(%(batch_id)s),
    toDateTime64(%(start)s, 3, 'Europe/Moscow'),
    toDateTime64(%(end)s, 3, 'Europe/Moscow'),
    toUInt64(%(expected_rows)s),
    %(state)s
"""

STORED_MESSAGES_SQL = """
SELECT _topic, _partition, _offset, etl_batch_id
FROM storage.nk_well_clean
UNION ALL
SELECT _topic, _partition, _offset, etl_batch_id
FROM staging.nk_well_errors
"""

EXPECTED_ROWS_SQL = f"""
SELECT uniqExact(tuple(_topic, _partition, _offset))
FROM staging.nk_well_raw
WHERE record_inserted_at > toDateTime64(%(start)s, 3, 'Europe/Moscow')
  AND record_inserted_at <= toDateTime64(%(end)s, 3, 'Europe/Moscow')
  AND (_topic, _partition, _offset) NOT IN (
      SELECT _topic, _partition, _offset
      FROM ({STORED_MESSAGES_SQL})
      WHERE etl_batch_id != toUUID(%(batch_id)s)
  )
"""

VALID_COLUMNS = """
well_id, well_type, event_time, parameter, value, unit, n_obs, flag,
_message_timestamp, _topic, _partition, _offset, raw_record_inserted_at
"""

ERROR_COLUMNS = """
well_id, well_type, `timestamp`, parameter, value, unit, n_obs, flag,
_message_timestamp, _topic, _partition, _offset, _error, _raw_message,
raw_record_inserted_at, error_reason
"""


def report_failure(context):
    ti = context["ti"]
    LOGGER.error("[ALERT] %s.%s run=%s: %s", ti.dag_id, ti.task_id, ti.run_id, context.get("exception"))


def write_state(hook, batch, state, expected_rows):
    params = {**batch, "state": state, "expected_rows": expected_rows}
    hook.run(WRITE_STATE_SQL, parameters=params)


def load_branch(batch, target, view, columns):
    if not batch:
        return 0

    hook = ClickHouseHook(clickhouse_conn_id=CONN_ID)
    completed = hook.get_first(COMPLETED_COUNT_SQL, parameters=batch)[0]

    if completed is None:
        hook.run(
            f"""
            INSERT INTO {target} ({columns}, etl_batch_id)
            SELECT {columns}, toUUID(%(batch_id)s)
            FROM {view}(inserted_at_start = %(start)s, inserted_at_end = %(end)s)
            WHERE (_topic, _partition, _offset) NOT IN (
                SELECT _topic, _partition, _offset FROM ({STORED_MESSAGES_SQL})
            )
            ORDER BY raw_record_inserted_at, _topic, _partition, _offset
            LIMIT 1 BY _topic, _partition, _offset
            """,
            parameters=batch,
        )

    row = hook.get_first(
        f"SELECT count() FROM {target} WHERE etl_batch_id = toUUID(%(batch_id)s)",
        parameters=batch,
    )
    return int(row[0])


@task
def prepare_batch(watermarks):
    hook = ClickHouseHook(clickhouse_conn_id=CONN_ID)
    opened = hook.get_records(OPEN_BATCH_SQL)
    if len(opened) > 1:
        raise RuntimeError("More than one open ETL batch")

    if opened:
        batch_id, start, end, expected_at_open = opened[0]
        return {
            "batch_id": batch_id,
            "start": start,
            "end": end,
            "expected_at_open": int(expected_at_open),
        }

    start, end = watermarks[0]
    if end is None:
        return {}

    batch = {"batch_id": str(uuid4()), "start": start, "end": end}
    expected = int(hook.get_first(EXPECTED_ROWS_SQL, parameters=batch)[0])
    if expected == 0:
        return {}

    batch["expected_at_open"] = expected
    write_state(hook, batch, "opened", expected)
    return batch


@task
def load_valid_data(batch):
    return load_branch(batch, "storage.nk_well_clean", "staging.nk_well_valid_view", VALID_COLUMNS)


@task
def load_error_data(batch):
    return load_branch(batch, "staging.nk_well_errors", "staging.nk_well_errors_view", ERROR_COLUMNS)


@task
def check_results(batch, inserted_rows, inserted_errors):
    expected = 0

    if batch:
        hook = ClickHouseHook(clickhouse_conn_id=CONN_ID)
        completed = hook.get_first(COMPLETED_COUNT_SQL, parameters=batch)[0]
        expected = (
            int(completed)
            if completed is not None
            else int(hook.get_first(EXPECTED_ROWS_SQL, parameters=batch)[0])
        )
        if expected < batch["expected_at_open"] or inserted_rows + inserted_errors != expected:
            raise RuntimeError(
                f"Batch {batch['batch_id']} balance failed: expected={expected}, "
                f"valid={inserted_rows}, errors={inserted_errors}, initially={batch['expected_at_open']}"
            )
        if completed is None:
            write_state(hook, batch, "completed", expected)

    return {
        "batch_id": batch.get("batch_id"),
        "expected_rows": expected,
        "inserted_rows": inserted_rows,
        "inserted_errors": inserted_errors,
    }


@task
def notify(result):
    LOGGER.info("ETL summary: %s", result)


@task_group(group_id="load_group")
def load_group():
    watermark = SQLExecuteQueryOperator(
        task_id="get_max_raw_inserted_at",
        conn_id=CONN_ID,
        sql=WATERMARK_SQL,
        do_xcom_push=True,
    )
    batch = prepare_batch(watermark.output)
    return {"batch": batch, "valid": load_valid_data(batch), "errors": load_error_data(batch)}


@dag(
    dag_id="nk_well_incremental_etl_dag",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
        "sla": timedelta(minutes=10),
        "on_failure_callback": report_failure,
    },
    tags=["lab8", "nk_well"],
)
def nk_well_incremental_etl():
    loads = load_group()
    notify(check_results(loads["batch"], loads["valid"], loads["errors"]))


dag = nk_well_incremental_etl()
