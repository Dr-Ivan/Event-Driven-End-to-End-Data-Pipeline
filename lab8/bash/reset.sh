#!/usr/bin/env bash
set -euo pipefail

if (( $# != 0 )); then
    printf 'Использование: bash bash/reset.sh\n' >&2
    exit 2
fi

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_project_directory

clickhouse_volumes="$compose_dir/clickhouse/fs/volumes"
data_dirs=(
    "$compose_dir/kafka/fs/volumes/kafka-data"
    "$clickhouse_volumes/clickhouse-node-01/db"
    "$clickhouse_volumes/clickhouse-keeper-01/clickhouse"
)
for directory in "${data_dirs[@]}"; do
    if [[ $(realpath -m -- "$directory") != "$directory" || ( -e $directory && ! -d $directory ) ]] ||
        mountpoint -q -- "$directory"; then
        printf 'Сброс остановлен. Проверьте путь каталога данных %s.\n' "$directory" >&2
        exit 1
    fi
done

mkdir -p "$repo_root/run-logs"
exec 9>"$repo_root/run-logs/load.lock"
if ! flock -n 9; then
    printf 'Сброс остановлен. Загрузка данных или другой сброс ещё выполняется.\n' >&2
    exit 1
fi

compose down --remove-orphans
remaining=$(docker_local ps -aq --filter "label=com.docker.compose.project=$project_name")
if [[ -n $remaining ]]; then
    printf 'Сброс остановлен. Остались контейнеры проекта %s.\n%s\n' "$project_name" "$remaining" >&2
    exit 1
fi

if (( EUID == 0 )); then
    rm -rf --one-file-system -- "${data_dirs[@]}"
else
    sudo rm -rf --one-file-system -- "${data_dirs[@]}"
fi

printf 'Сброс завершён. Данные Kafka, ClickHouse и Keeper удалены.\n'
