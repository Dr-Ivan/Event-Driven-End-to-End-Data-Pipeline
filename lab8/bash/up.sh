#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_project_directory

airflow_env="$compose_dir/airflow/.env"
if [[ ! -f $airflow_env ]]; then
    printf 'AIRFLOW_UID=%s\n' "$(id -u)" > "$airflow_env"
fi

clickhouse_volumes="$compose_dir/clickhouse/fs/volumes"
mkdir -p "$repo_root"/{data,plots,run-logs} \
    "$compose_dir"/airflow/{logs,plugins,volumes/postgres}
mkdir -p -m 775 \
    "$compose_dir"/kafka/fs/volumes/kafka-data \
    "$clickhouse_volumes"/clickhouse-node-01/{db,log} \
    "$clickhouse_volumes"/clickhouse-keeper-01/{clickhouse,log}

chmod a+r -- \
    "$clickhouse_volumes/clickhouse-node-01/etc/clickhouse-server/config.d/config.xml" \
    "$clickhouse_volumes/clickhouse-node-01/etc/clickhouse-server/users.d/users.xml" \
    "$clickhouse_volumes/clickhouse-keeper-01/etc/clickhouse-keeper/keeper_config.xml" \
    "$repo_root/stream_generator.py"

if ! docker_local image inspect "$airflow_image" >/dev/null 2>&1; then
    compose build airflow-scheduler
fi
compose up -d --wait --wait-timeout 360
compose ps --all
clickhouse_query --query 'SELECT version(), 1 AS ok'
