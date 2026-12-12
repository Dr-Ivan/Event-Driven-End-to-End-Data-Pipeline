#!/usr/bin/env bash
set -euo pipefail

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_project_directory

mkdir -p "$repo_root/plots"
docker_local run --rm --pull=never --network "${project_name}_default" \
    --user "$(id -u):$(id -g)" --env HOME=/tmp --workdir /work \
    --mount "type=bind,source=$repo_root/plot_metrics.py,target=/work/plot_metrics.py,readonly" \
    --mount "type=bind,source=$repo_root/plots,target=/work/plots" \
    --entrypoint bash "$airflow_image" -ceu '
        python -m pip install --no-cache-dir --target /tmp/lab8-plot-deps matplotlib==3.10.1
        PYTHONPATH=/tmp/lab8-plot-deps python /work/plot_metrics.py "$@" --output-dir /work/plots
    ' bash "$@"
printf 'Каталог графиков: %s\n' "$repo_root/plots"
