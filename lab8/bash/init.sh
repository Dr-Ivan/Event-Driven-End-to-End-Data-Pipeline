#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_project_directory

kafka_cli kafka-topics.sh --create --if-not-exists \
    --topic "$topic" --partitions "$partition_count" --replication-factor 1
description=$(kafka_cli kafka-topics.sh --describe --topic "$topic")
printf '%s\n' "$description"
if ! grep -Eq 'PartitionCount:[[:space:]]*3([[:space:]]|$)' <<<"$description" \
    || ! grep -Eq 'ReplicationFactor:[[:space:]]*1([[:space:]]|$)' <<<"$description"; then
    printf 'Топик %s должен иметь 3 партиции и фактор репликации 1.\n' "$topic" >&2
    exit 1
fi

clickhouse_query --multiquery < "$repo_root/sql/init.sql"

if ! compose exec -T airflow-scheduler airflow connections get click_test >/dev/null 2>&1; then
    compose exec -T airflow-scheduler airflow connections add click_test \
        --conn-type clickhouse --conn-host clickhouse-single-node --conn-port 8123 \
        --conn-login default --conn-schema default
fi
if ! compose exec -T airflow-scheduler airflow connections get kafka_default >/dev/null 2>&1; then
    compose exec -T airflow-scheduler airflow connections add kafka_default --conn-type kafka \
        --conn-extra '{"bootstrap.servers":"kafka:9092","group.id":"airflow_nk_well_group","security.protocol":"PLAINTEXT","auto.offset.reset":"earliest","enable.auto.commit":false}'
fi

compose exec -T airflow-scheduler python - <<'PY'
from airflow.hooks.base import BaseHook
from airflow.models import DagBag
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from confluent_kafka import Consumer

dag_bag = DagBag(include_examples=False)
expected_dags = {"nk_well_kafka_watcher_dag", "nk_well_incremental_etl_dag"}
if dag_bag.import_errors:
    raise SystemExit(dag_bag.import_errors)
missing = expected_dags.difference(dag_bag.dags)
if missing:
    raise SystemExit(f"DAG отсутствуют: {sorted(missing)}")

result = ClickHouseHook(clickhouse_conn_id="click_test").get_first("SELECT 1")
if result is None or result[0] != 1:
    raise SystemExit(f"Проверка ClickHouse не пройдена: {result}")
print("ClickHouse: SELECT 1 OK")

consumer = Consumer(BaseHook.get_connection("kafka_default").extra_dejson)
try:
    metadata = consumer.list_topics(topic="nk_well_stream", timeout=10)
    topic = metadata.topics.get("nk_well_stream")
    if topic is None or topic.error is not None or len(topic.partitions) != 3:
        raise SystemExit("Kafka: топик с 3 партициями недоступен")
    print(f"Kafka: подключение OK, партиции {sorted(topic.partitions)}")
finally:
    consumer.close()
PY

for dag in nk_well_incremental_etl_dag nk_well_kafka_watcher_dag; do
    deadline=$((SECONDS + 120))
    until output=$(compose exec -T airflow-scheduler airflow dags unpause "$dag" 2>&1); do
        if (( SECONDS >= deadline )); then
            printf '%s\n' "$output" >&2
            exit 1
        fi
        sleep 5
    done
    printf '%s\n' "$output"
done

printf 'Топик, таблицы и подключения готовы. Оба DAG включены.\n'
