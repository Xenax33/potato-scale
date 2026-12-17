#!/usr/bin/env bash
# Lifecycle of experiment 001. Every experiment has a lab.sh with the same commands.
#
#   ./lab.sh preview [N]            print N sample events
#   ./lab.sh generate --size S      generate a dataset (S / M / L, or --events N; see --help)
#   ./lab.sh up mongo|postgres|timescale   start one engine (stops the others)
#   ./lab.sh load VARIANT [--size S]  load a dataset into M1 M2 M3 P1 T1 T2 from empty, timed (--help)
#   ./lab.sh compare-indexes [--cluster]  B-tree vs BRIN on created_at, on the loaded P1 table (--help)
#   ./lab.sh bench VARIANT [--size S]  benchmark a freshly loaded variant: reads, writes, retention (--help)
#   ./lab.sh status                 what's running, how much disk is used
#   ./lab.sh down                   stop containers, keep data
#   ./lab.sh clean [--yes]          delete containers, volumes, images and generated data
#
# Generated data goes to DATA_DIR (default: ./data, ignored by git). To keep it somewhere else,
# put DATA_DIR=/some/path/001-activity-logs in a .lab.env file next to this script (also ignored).
set -euo pipefail
cd "$(dirname "$0")"

EXP_DATA_NAME="001-activity-logs"
[[ -f .lab.env ]] && source .lab.env
DATA_DIR="${DATA_DIR:-$PWD/data}"
PY_IMAGE="python:3.13-slim"
ALL_PROFILES=(--profile mongo --profile postgres --profile timescale)

usage() { sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; }

python_run() {
  docker run --rm -u "$(id -u):$(id -g)" \
    -v "$PWD/generator:/app:ro" -v "$DATA_DIR:/data" \
    "$PY_IMAGE" python -I /app/generate.py "$@"
}

cmd="${1:-help}"; shift || true
case "$cmd" in
  preview)
    mkdir -p "$DATA_DIR"
    python_run --preview "${1:-5}"
    ;;
  generate)
    mkdir -p "$DATA_DIR"
    python_run --out /data "$@"
    ;;
  up)
    engine="${1:?usage: ./lab.sh up mongo|postgres|timescale}"
    docker compose "${ALL_PROFILES[@]}" stop >/dev/null 2>&1 || true   # one engine at a time
    docker compose --profile "$engine" up -d --wait
    docker compose --profile "$engine" ps
    ;;
  load)
    DATA_DIR="$DATA_DIR" PY_IMAGE="$PY_IMAGE" exec loaders/load.sh "$@"
    ;;
  compare-indexes)
    exec postgres/compare-indexes.sh "$@"
    ;;
  bench)
    DATA_DIR="$DATA_DIR" exec bench/bench.sh "$@"
    ;;
  status)
    docker compose "${ALL_PROFILES[@]}" ps
    echo; echo "Generated data in $DATA_DIR:"; du -sh "$DATA_DIR"/* 2>/dev/null || echo "  (none)"
    echo; docker system df
    ;;
  down)
    docker compose "${ALL_PROFILES[@]}" down
    ;;
  clean)
    real="$(realpath -m "$DATA_DIR")"
    case "$real" in
      "$PWD/data" | */"$EXP_DATA_NAME") ;;
      *) echo "Refusing to delete '$real': DATA_DIR must be ./data or end in /$EXP_DATA_NAME" >&2; exit 1 ;;
    esac
    echo "This deletes experiment 001's containers, database volumes, images and the folder:"
    echo "  $real"
    if [[ "${1:-}" != "--yes" ]]; then
      read -r -p "Type 'delete' to continue: " answer
      [[ "$answer" == "delete" ]] || { echo "Cancelled."; exit 1; }
    fi
    docker compose "${ALL_PROFILES[@]}" down -v --rmi all
    docker image rm "$PY_IMAGE" 2>/dev/null || true
    rm -rf -- "$real"
    echo "Clean. Commit any results you want to keep before running this."
    ;;
  help | -h | --help | *)
    usage
    ;;
esac
