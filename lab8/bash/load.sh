#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_project_directory

rate="${1:-1000}"
batch_size="${2:-5000}"
if (( $# > 2 )) || [[ ! $rate =~ ^[0-9]+$ || ! $batch_size =~ ^[1-9][0-9]*$ ]]; then
    printf 'Использование: bash bash/load.sh [сообщений_в_секунду] [строк_в_партии]\n' >&2
    exit 2
fi

mkdir -p "$repo_root"/{data,run-logs}
exec 9>"$repo_root/run-logs/load.lock"
if ! flock -n 9; then
    printf 'Генератор уже запущен из этого каталога.\n' >&2
    exit 1
fi

stored_rows=$(clickhouse_query --query "
    SELECT (SELECT count() FROM staging.nk_well_raw)
         + (SELECT count() FROM storage.nk_well_clean)
         + (SELECT count() FROM staging.nk_well_errors)
")
if [[ $stored_rows != 0 ]]; then
    offsets=$(kafka_cli kafka-get-offsets.sh --topic "$topic" --time -1)
    if ! awk -F: -v topic="$topic" '$1 == topic && $3 > 0 { found = 1 } END { exit !found }' <<<"$offsets"; then
        printf 'ClickHouse содержит данные, а топик %s пуст. Сверьте состояние стенда перед загрузкой.\n' "$topic" >&2
        exit 1
    fi
fi

csv="$repo_root/data/wells_dataset.csv"
sha256=ac3bd8398688893b163fa9796110d00572bb2cace6d91f45893c27d93fe24b5a
dataset_url=https://huggingface.co/datasets/Arailym-tleubayeva/NK-Oil-Well-Sensor-Monitoring-v2/resolve/4004bb78ca8811a87c2892a89e457c59d22ace2b/wells_dataset.csv
if [[ ! -f $csv ]]; then
    temporary_csv=$(mktemp "$repo_root/data/.wells_dataset.XXXXXX")
    trap 'rm -f -- "$temporary_csv"' EXIT
    curl --fail --location --retry 3 --connect-timeout 20 --max-time 300 \
        --output "$temporary_csv" "$dataset_url"
    printf '%s  %s\n' "$sha256" "$temporary_csv" | sha256sum --check
    chmod 644 -- "$temporary_csv"
    mv -- "$temporary_csv" "$csv"
    trap - EXIT
fi
printf '%s  %s\n' "$sha256" "$csv" | sha256sum --check

run_log=$(mktemp --suffix=.log "$repo_root/run-logs/generator_$(date +%Y%m%d_%H%M%S)_XXXXXX")
printf 'Ожидается %s сообщений. Лог: %s\n' "$expected_rows" "$run_log"
printf 'rate=%s batch_size=%s\n' "$rate" "$batch_size"
for attempt in 1 2 3; do
    if docker_local run --rm --pull=never --name "${project_name}-generator" \
        --network "${project_name}_default" \
        --mount "type=bind,source=$repo_root/stream_generator.py,target=/work/stream_generator.py,readonly" \
        --mount "type=bind,source=$csv,target=/work/wells_dataset.csv,readonly" \
        --entrypoint python "$airflow_image" /work/stream_generator.py \
        --csv /work/wells_dataset.csv --topic "$topic" --rate "$rate" --batch-size "$batch_size" --resume \
        2>&1 | tee -a "$run_log"; then
        break
    else
        status=$?
    fi
    if (( status != 75 || attempt == 3 )); then
        exit "$status"
    fi
    printf 'Таймаут Kafka. Через 10 секунд повторим сверку топика и продолжим загрузку.\n' | tee -a "$run_log"
    sleep 10
done
if ! grep -Fxq "total_delivered=$expected_rows" "$run_log"; then
    printf 'Генератор не подтвердил ожидаемое количество сообщений.\n' >&2
    exit 1
fi
