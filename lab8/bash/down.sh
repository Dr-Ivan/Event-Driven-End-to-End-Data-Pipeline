#!/usr/bin/env bash
set -euo pipefail

if (( $# != 0 )); then
    printf 'Использование: bash bash/down.sh\n' >&2
    exit 2
fi

source "$(dirname -- "${BASH_SOURCE[0]}")/common.sh"
require_project_directory
compose down
