#!/usr/bin/env bash

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
compose_dir="$repo_root/clickhouse-airflow-kafka-final"
compose_file=docker-compose-clickhouse-airflow-kafka-final.yaml
project_name=lab8
airflow_image=apache/airflow-with-ch-kafka-plugins:2.11.2
topic=nk_well_stream
expected_rows=258387
partition_count=3

docker_command=(docker)
if (( EUID != 0 )) && ! docker info --format '{{.ServerVersion}}' >/dev/null 2>&1; then
    docker_command=(sudo docker)
fi

docker_local() {
    "${docker_command[@]}" "$@"
}

compose() (
    cd -- "$compose_dir"
    docker_local compose --project-name "$project_name" --file "$compose_file" "$@"
)

require_project_directory() {
    local directories directory
    directories=$(docker_local ps -a --filter "label=com.docker.compose.project=$project_name" \
        --format '{{.Label "com.docker.compose.project.working_dir"}}')
    while IFS= read -r directory; do
        if [[ -n $directory && $directory != "$compose_dir" && ! $directory -ef "$compose_dir" ]]; then
            printf 'Проект %s уже создан из каталога %s.\n' "$project_name" "$directory" >&2
            printf 'Выполните bash bash/down.sh из корня той копии, где запущен проект.\n' >&2
            return 1
        fi
    done <<<"$directories"
}

kafka_cli() {
    local command="$1"
    shift
    compose exec -T kafka "/opt/kafka/bin/$command" --bootstrap-server kafka:9092 "$@"
}

clickhouse_query() {
    compose exec -T clickhouse-single-node clickhouse-client "$@"
}
