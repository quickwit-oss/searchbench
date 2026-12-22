#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
storage=local
[[ "${INFINO_URI:-}" == *://* ]] && storage="${INFINO_URI%%://*}"
export ENGINE_NAME="Infino"
export ENGINE_TAGS='["Rust","SQL","Embedded","Full-text index","BM25"]'
# Results and load records are keyed by this label: keep local and object-store runs apart.
export SEARCHBENCH_VERSION="${SEARCHBENCH_VERSION:-${storage}}"
export SEARCHBENCH_QUERIES="${SEARCHBENCH_QUERIES:-queries.sql}"
exec ../lib/benchmark.sh "$@"
