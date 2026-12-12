#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export ENGINE_NAME="CSearch"
export ENGINE_TAGS='["C","Bespoke","TemplateCube","ZSTD"]'
export SEARCHBENCH_QUERIES="${SEARCHBENCH_QUERIES:-queries.dsl}"
exec ../lib/benchmark.sh "$@"
