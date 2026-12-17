#!/usr/bin/env bash
# Benchmark one freshly loaded variant: reads cold and warm, then writes and retention (which change the data).
#
#   ./lab.sh bench VARIANT [--size S|M|L | --dataset NAME] [--runs N] [--cold-runs N] [--phases LIST]
#
#   VARIANT       M1 M2 M3 P1 T1 T2, loaded with ./lab.sh load VARIANT just before (the row count is checked)
#   --runs        timed warm runs per query (default 30; slow queries stop after 120 s, with at least 5)
#   --cold-runs   cold runs per query (default 10): database restarted and OS page cache dropped before each
#   --phases      any of cold,warm,w1,w2,r1 (default: all, in that order; warm right before the writes so
#                 W2 starts from warm caches)
#
# Queries Q1..Q8 use the same parameters on every variant, picked once per dataset by bench/params.py and
# saved to results/bench/params-<dataset>.json. The client runs in its own container (potato-001-bench),
# outside the database's CPU limit. Every timed operation goes to results/bench/raw/<variant>-<dataset>.csv,
# the summary to results/bench/<variant>-<dataset>.json. Afterwards the data has changed (W1/W2 added events,
# R1 deleted the oldest): reload the variant before benchmarking it again.
set -euo pipefail
cd "$(dirname "$0")/.."
DATA_DIR="${DATA_DIR:-$PWD/data}"
IMAGE=potato-001-bench
ALL_PROFILES=(--profile mongo --profile postgres --profile timescale)

usage() { sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit 1; }

variant="${1:-}"; variant="${variant^^}"; shift || true
size=S dataset="" runs=30 cold_runs=10 phases="cold,warm,w1,w2,r1"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --size) size="${2^^}"; shift 2 ;;
    --dataset) dataset="$2"; shift 2 ;;
    --runs) runs="$2"; shift 2 ;;
    --cold-runs) cold_runs="$2"; shift 2 ;;
    --phases) phases="$2"; shift 2 ;;
    *) echo "Unknown option: $1" >&2; usage ;;
  esac
done
case "$variant" in
  M1|M2|M3) engine=mongo ;;
  P1)       engine=postgres ;;
  T1|T2)    engine=timescale ;;
  *) usage ;;
esac
dataset="${dataset:-$size-3y-seed42}"
src="$DATA_DIR/$dataset"
[[ -f "$src/manifest.json" ]] || { echo "No dataset at $src" >&2; exit 1; }
project=$(sed -n 's/^name: *//p' docker-compose.yml)
net="${project}_default"
label="$variant-$dataset"
mkdir -p results/bench/raw
params="params-$dataset.json"
raw="raw/$label.csv"
phase_log="results/bench/raw/$label.phases.jsonl"
now_ms() { echo $(( $(date +%s%N) / 1000000 )); }
throttles() { cat /sys/devices/system/cpu/cpu*/thermal_throttle/core_throttle_count 2>/dev/null | awk '{ s += $1 } END { print s + 0 }'; }
has() { [[ ",$phases," == *",$1,"* ]]; }

echo "Benchmarking $variant on $dataset (phases: $phases)"
docker build -q -t "$IMAGE" bench >/dev/null

if [[ ! -f results/bench/$params ]]; then
  echo "→ picking query parameters from the dataset (once per dataset, untimed)"
  docker run --rm -u "$(id -u):$(id -g)" -v "$src:/data:ro" -v "$PWD/results/bench:/results" "$IMAGE" \
    python -I params.py /data "/results/$params"
fi

docker compose --profile "$engine" ps --status running -q "$engine" | grep -q . \
  || { echo "$engine isn't running. Load the variant first: ./lab.sh load $variant --dataset $dataset" >&2; exit 1; }

CG=""
find_cgroup() {
  local id; id=$(docker inspect -f '{{.Id}}' "$(docker compose ps -q "$engine")")
  for CG in "/sys/fs/cgroup/system.slice/docker-$id.scope" "/sys/fs/cgroup/docker/$id" ""; do
    [[ -z $CG || -r $CG/cpu.stat ]] && break
  done
}
client() {
  docker run --rm -u "$(id -u):$(id -g)" --network "$net" -v "$PWD/results/bench:/results" -v /sys/fs/cgroup:/sys/fs/cgroup:ro \
    -e DB_CGROUP="$CG" "$IMAGE" python -I run.py "$1" "$variant" "/results/$params" --raw "/results/$raw" "${@:2}"
}
restart_db() {                # cold start: database restarted, OS page cache dropped
  docker compose stop "$engine" >/dev/null 2>&1
  sync
  # Needs root on the host; a privileged container has it. It only empties caches, it changes no setting.
  docker run --rm --privileged "$IMAGE" sh -c 'echo 3 > /proc/sys/vm/drop_caches'
  docker compose --profile "$engine" up -d --wait >/dev/null 2>&1
}

find_cgroup
if has warm || has cold || has w1; then
  echo "→ check: $variant loaded and untouched"
  client check || { echo "Not a fresh $variant. Reload it: ./lab.sh load $variant --dataset $dataset" >&2; exit 1; }
fi
rm -f "results/bench/$raw" "$phase_log"

windows=() phase_throttles=()
run_phase() {                 # run_phase NAME COMMAND...  records the phase's time window and throttle events
  local name=$1; shift
  local t0 th0; t0=$(now_ms); th0=$(throttles)
  "$@"
  windows+=("\"$name\": {\"from_ms\": $t0, \"to_ms\": $(now_ms)}")
  phase_throttles+=("\"$name\": $(( $(throttles) - th0 ))")
}

warm() {
  echo "→ warm reads: Q1..Q8, warmed up, then $runs timed runs each"
  client reads --mode warm --runs "$runs" >> "$phase_log"
}
cold() {
  echo "→ cold reads: $cold_runs runs per query, each after a database restart with the OS cache dropped"
  local q i
  for q in Q1 Q1_page200 Q1_keyset Q2 Q3 Q4 Q5 Q6 Q7 Q8; do
    for ((i = 0; i < cold_runs; i++)); do
      restart_db
      find_cgroup
      client read-once --mode cold --query "$q" --index "$i" > /dev/null
    done
    echo "  cold $q done"
  done
}
w1() {
  echo "→ W1: 1,000,000 events in batches of 500 from 4 writers, as fast as they go"
  client w1 | tee -a "$phase_log"
}
w2() {
  echo "→ W2: 60 s of writes at 5,000 events/s, with Q1..Q5 at 20/s"
  client w2 | tee -a "$phase_log"
}
r1() {
  echo "→ R1: delete everything older than 2 years, Q1 probed 10 times/s meanwhile"
  client r1 | tee -a "$phase_log"
}

for p in cold warm w1 w2 r1; do
  if has $p; then run_phase "$p" $p; fi
done

container=$(docker compose ps -q "$engine")
read -r nano_cpus mem_bytes < <(docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' "$container")
image=$(docker inspect -f '{{.Config.Image}}' "$container")
cat > "results/bench/raw/$label.meta.json" <<JSON
{
  "variant": "$variant", "engine": "$engine", "image": "$(docker image inspect -f '{{index .RepoDigests 0}}' "$image")",
  "dataset": "$dataset", "params": "$params",
  "cpus": $(awk -v n="$nano_cpus" 'BEGIN { print n / 1e9 }'), "memory_gb": $(awk -v b="$mem_bytes" 'BEGIN { print b / 2^30 }'),
  "warm_runs": $runs, "cold_runs": $cold_runs, "phases": "$phases",
  "note": "latency as the client sees it, all rows fetched; percentiles are nearest-rank; CPU and disk are the database container's",
  "cooling_profile": "$(cat /sys/firmware/acpi/platform_profile 2>/dev/null || echo unknown)",
  "cpu_throttle_events": {$(IFS=,; echo "${phase_throttles[*]}" | sed 's/,"/, "/g')},
  "windows": {$(IFS=,; echo "${windows[*]}" | sed 's/},"/}, "/g')},
  "date": "$(date -u +%F)"
}
JSON
CG=""
client summarize --phases "/results/raw/$label.phases.jsonl" --meta "/results/raw/$label.meta.json" \
  --out "/results/$label.json"
rm -f "results/bench/raw/$label.meta.json"
echo "Saved results/bench/$label.json (every timed operation: results/bench/$raw)."
has w1 || has w2 || has r1 && echo "The data has changed: reload $variant before benchmarking it again."
exit 0
