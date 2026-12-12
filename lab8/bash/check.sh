#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_project_directory

wait_seconds="${1:-600}"
if (( $# > 1 )) || [[ ! $wait_seconds =~ ^[1-9][0-9]*$ ]]; then
    printf 'Использование: bash bash/check.sh [секунд_ожидания]\n' >&2
    exit 2
fi

expected_offset=$((expected_rows / partition_count))
group_ready() {
    awk -v topic="$topic" -v expected="$expected_offset" '
        $2 == topic && $3 ~ /^[012]$/ {
            if ($4 == expected && $5 == expected && $6 ~ /^0$/) {
                ready[$3] = 1
            }
        }
        END { exit !(ready[0] && ready[1] && ready[2]) }
    ' <<<"$1"
}

deadline=$((SECONDS + wait_seconds))
while true; do
    progress=$(clickhouse_query --query "
        SELECT
            (SELECT count() FROM staging.nk_well_raw),
            (SELECT count() FROM storage.nk_well_clean),
            (SELECT count() FROM staging.nk_well_errors),
            (SELECT uniqExact(batch_id) FROM storage.nk_well_etl_batches
             WHERE state = 'opened' AND batch_id NOT IN
                 (SELECT batch_id FROM storage.nk_well_etl_batches WHERE state = 'completed'))
        FORMAT TabSeparatedRaw
    ")
    read -r raw_rows clean_rows error_rows open_batches <<<"$progress"
    if (( raw_rows >= expected_rows && clean_rows + error_rows >= expected_rows && open_batches == 0 )); then
        if clickhouse_group=$(kafka_cli kafka-consumer-groups.sh --describe --group clickhouse_nk_well_group 2>&1) \
            && group_ready "$clickhouse_group" \
            && airflow_group=$(kafka_cli kafka-consumer-groups.sh --describe --group airflow_nk_well_group 2>&1) \
            && group_ready "$airflow_group"; then
            break
        fi
    fi
    printf 'Ожидание. raw=%s clean=%s errors=%s open_batches=%s\n' \
        "$raw_rows" "$clean_rows" "$error_rows" "$open_batches"
    if (( SECONDS >= deadline )); then
        printf 'Обработка не завершилась за %s секунд.\n' "$wait_seconds" >&2
        printf '%s\n' "${clickhouse_group:-}" "${airflow_group:-}" >&2
        exit 1
    fi
    sleep 10
done

printf '%s\n' "$clickhouse_group" "$airflow_group"
result=$(clickhouse_query --multiquery --format TabSeparatedRaw < "$repo_root/sql/check.sql")
read -r raw_rows raw_messages clean_rows error_rows unmatched_keys daily_groups daily_hours wells <<<"$result"

printf 'raw_rows=%s raw_messages=%s clean_rows=%s error_rows=%s unmatched_keys=%s\n' \
    "$raw_rows" "$raw_messages" "$clean_rows" "$error_rows" "$unmatched_keys"
printf 'daily_groups=%s daily_hours=%s wells=%s\n' "$daily_groups" "$daily_hours" "$wells"
clickhouse_query --query "
    SELECT error_reason, count() AS rows
    FROM staging.nk_well_errors
    GROUP BY error_reason
    ORDER BY rows DESC
    FORMAT PrettyCompact
"

if (( raw_messages != expected_rows || clean_rows + error_rows != expected_rows ||
      unmatched_keys != 0 || daily_hours != clean_rows || wells != 10 )); then
    printf 'Сверка слоев не пройдена.\n' >&2
    exit 1
fi
printf 'Сверка пройдена. Обработано %s сообщений.\n' "$raw_messages"
