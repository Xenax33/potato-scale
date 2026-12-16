#!/usr/bin/env bash
# Load a generated dataset into one variant, starting from an empty database, and time every step.
#
#   ./lab.sh load VARIANT [--size S|M|L | --dataset NAME] [--jobs N] [--chunk-days N] [--runs N]
#
#   VARIANT        M1 M2 M3 (MongoDB) · P1 (Postgres) · T1 T2 (TimescaleDB)
#   --jobs         parallel load streams (default 2, one per database vCPU)
#   --chunk-days   T1/T2 chunk size in days (default 7)
#   --runs         repeat the whole load N times and report the median (default 3)
#
# Steps: empty database -> table/collection -> bulk load with each engine's own tool (COPY / mongorestore)
#        -> indexes -> VACUUM ANALYZE (Postgres) -> compression + daily aggregate (T2) -> row count and sizes.
# Before the timed part, the dataset is converted once into each engine's load format (cached next to it),
# so the timing measures the database, not the converter; the files are then copied to the SSD so the
# HDD's seek time isn't measured either. Load clients run in their own containers,
# outside the database's CPU limit, like an application server would.
# Writes results/load/<variant>-<dataset>.json (median and every run)
set -euo pipefail
cd "$(dirname "$0")/.."
EXP_DIR=$PWD
DATA_DIR="${DATA_DIR:-$PWD/data}"
PY_IMAGE="${PY_IMAGE:-python:3.13-slim}"
STAGE_DIR="${STAGE_DIR:-$HOME/.cache/potato-scale/001-load-stage}"   # on the SSD, deleted after the load
ALL_PROFILES=(--profile mongo --profile postgres --profile timescale)

usage() { sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit 1; }

variant="${1:-}"; variant="${variant^^}"; shift || true
size=S dataset="" jobs=2 chunk_days=7 runs=3
while [[ $# -gt 0 ]]; do
  case "$1" in
    --size) size="${2^^}"; shift 2 ;;
    --dataset) dataset="$2"; shift 2 ;;
    --jobs) jobs="$2"; shift 2 ;;
    --chunk-days) chunk_days="$2"; shift 2 ;;
    --runs) runs="$2"; shift 2 ;;
    *) echo "Unknown option: $1" >&2; usage ;;
  esac
done
case "$variant" in
  M1|M2) engine=mongo fmt=bson ;;
  M3)    engine=mongo fmt=bson-ts ;;
  P1)    engine=postgres fmt=pg ;;
  T1|T2) engine=timescale fmt=pg ;;
  *) usage ;;
esac

dataset="${dataset:-$size-3y-seed42}"
src="$DATA_DIR/$dataset"
[[ -f "$src/manifest.json" ]] || { echo "No dataset at $src. Run: ./lab.sh generate --size $size" >&2; exit 1; }
expected=$(grep -o '"events": *[0-9]*' "$src/manifest.json" | head -1 | grep -o '[0-9]*$')
project=$(sed -n 's/^name: *//p' docker-compose.yml)
net="${project}_default"
image=$(docker compose --profile "$engine" config --images | head -1)
label="$variant"
[[ $engine == timescale && $chunk_days != 7 ]] && label="$variant-chunk${chunk_days}d"
[[ $jobs != 2 ]] && label="$label-jobs$jobs"     # 1 stream = rows in time order (see compare-indexes)
out="results/load/$label-$dataset.json"

PG_COLUMNS="created_at,store_id,item_id,sku_id,actor_id,channel,reason,ref_type,ref_id,stock_delta,stock_after,price_cents,price_delta_cents,cost_cents,cost_delta_cents,attributes,event_id"

psql_db()    { docker compose exec -T "$engine" psql -q -X -U postgres -d potato -v ON_ERROR_STOP=1 "$@"; }
mongosh_db() { docker compose exec -T -e VARIANT="$variant" mongo mongosh --quiet "$@"; }
now_ms()     { echo $(( $(date +%s%N) / 1000000 )); }
secs()       { awk -v ms="$1" 'BEGIN { printf "%.1f", ms / 1000 }'; }

# Resource use of the database container, read from its cgroup (the same counters cAdvisor feeds to
# Prometheus/Grafana, but exact per step instead of sampled every 5 s). Clients aren't included.
CG=""
find_cgroup() {
  local id; id=$(docker inspect -f '{{.Id}}' "$(docker compose ps -q "$engine")")
  for CG in "/sys/fs/cgroup/system.slice/docker-$id.scope" "/sys/fs/cgroup/docker/$id" ""; do
    [[ -z $CG || -r $CG/cpu.stat ]] && break
  done
  [[ -n $CG ]] || echo "  (cgroup not found: CPU, disk and memory won't be recorded)" >&2
}
throttles() {                 # CPU thermal-throttling events on the whole laptop, summed over its CPUs
  cat /sys/devices/system/cpu/cpu*/thermal_throttle/core_throttle_count 2>/dev/null | awk '{ s += $1 } END { print s + 0 }'
}
counters() {                  # prints: cpu_usec disk_read_bytes disk_write_bytes cpu_throttle_events
  [[ -n $CG ]] || { echo "0 0 0 $(throttles)"; return; }
  echo "$(awk '/^usage_usec/ { print $2 }' "$CG/cpu.stat") $(awk '{ for (i = 2; i <= NF; i++) {
      split($i, kv, "="); if (kv[1] == "rbytes") r += kv[2]; if (kv[1] == "wbytes") w += kv[2] } }
      END { print r + 0, w + 0 }' "$CG/io.stat") $(throttles)"
}

declare -A metric=()          # metric[step.field] = "run1 run2 run3 "
step_order=()
step() {                      # step NAME COMMAND...  runs one step, recording time, CPU and disk I/O
  local name=$1; shift
  echo "→ $name"
  local c0 c1 t0 ms
  read -r -a c0 < <(counters); t0=$(now_ms)
  "$@"
  ms=$(( $(now_ms) - t0 )); read -r -a c1 < <(counters)
  [[ -v metric[$name.seconds] ]] || step_order+=("$name")
  local s cpu
  s=$(secs "$ms")
  cpu=$(awk -v u=$(( c1[0] - c0[0] )) 'BEGIN { printf "%.1f", u / 1e6 }')
  metric[$name.seconds]+="$s "
  metric[$name.cpu_seconds]+="$cpu "
  metric[$name.avg_cpu_cores]+="$(awk -v c="$cpu" -v ms="$ms" 'BEGIN { printf "%.2f", ms ? c * 1000 / ms : 0 }') "
  metric[$name.disk_read_mb]+="$(( (c1[1] - c0[1]) / 1000000 )) "
  metric[$name.disk_write_mb]+="$(( (c1[2] - c0[2]) / 1000000 )) "
  metric[$name.cpu_throttle_events]+="$(( c1[3] - c0[3] )) "
  echo "  $name took $s s, database CPU $cpu s ($(awk -v c="$cpu" -v ms="$ms" 'BEGIN { printf "%.2f", ms ? c * 1000 / ms : 0 }') cores avg), wrote $(( (c1[2] - c0[2]) / 1000000 )) MB"
}

fresh_database() {
  docker compose "${ALL_PROFILES[@]}" rm -sf >/dev/null 2>&1 || true   # one engine at a time
  docker volume rm -f "${project}_${engine}-data" >/dev/null
  local log
  log=$(docker compose --profile "$engine" up -d --wait --quiet-pull 2>&1) || { echo "$log" >&2; return 1; }
}

create_schema() {
  case "$engine" in
    mongo)     mongosh_db /setup/setup.js ;;
    postgres)  psql_db < postgres/schema.sql ;;
    timescale) psql_db -v chunk_days="$chunk_days" < timescale/schema.sql >/dev/null ;;
  esac
}

prepare() {                   # untimed: convert the dataset to this engine's load format once, then reuse it
  docker run --rm -u "$(id -u):$(id -g)" -v "$EXP_DIR/loaders:/app:ro" -v "$src:/data" \
    "$PY_IMAGE" python -I /app/convert.py "$fmt" /data "/data/$fmt"
  files=("$src/$fmt"/*.gz)
}

load_stream() {               # load_stream FILE...  one stream: ready-made files -> the engine's bulk loader
  local client
  if [[ $engine == mongo ]]; then      # BSON passed through as is, like CSV to COPY (see convert.py)
    # --maintainInsertionOrder: insert in file order, as COPY does. mongorestore's default (unordered)
    # made the M3 time-series collection reopen buckets: ~4x the database CPU for the same data.
    client=(docker run --rm -i --network "$net" "$image"
            mongorestore --quiet --host mongo --db potato --collection inventory_events
            --maintainInsertionOrder --dir -)
  else
    client=(docker run --rm -i --network "$net" -e PGPASSWORD=potato "$image"
            psql -q -X -h "$engine" -U postgres -d potato -v ON_ERROR_STOP=1
            -c "COPY inventory_events ($PG_COLUMNS) FROM STDIN WITH (FORMAT csv)")
  fi
  zcat -- "$@" | "${client[@]}"
}

bulk_load() {                 # months are dealt round-robin over the streams
  local pids=() i k
  echo "  $expected events from ${#files[@]} files in $jobs streams"
  for ((i = 0; i < jobs; i++)); do
    local part=()
    for ((k = i; k < ${#files[@]}; k += jobs)); do part+=("${files[k]}"); done
    (( ${#part[@]} )) || continue
    load_stream "${part[@]}" &
    pids+=($!)
  done
  local failed=0
  for i in "${pids[@]}"; do wait "$i" || failed=1; done
  return $failed
}

create_indexes() {
  case "$engine" in
    mongo) mongosh_db /setup/indexes.js ;;
    *)     psql_db < postgres/indexes.sql ;;
  esac
}

measure() {                   # prints one JSON object: rows and sizes
  case "$engine" in
    mongo) mongosh_db --eval '
      const d = db.getSiblingDB("potato"), s = d.runCommand({ dbStats: 1 });
      print(JSON.stringify({ rows: d.inventory_events.countDocuments({}), table_bytes: s.storageSize,
        index_bytes: s.indexSize, database_bytes: s.totalSize, uncompressed_data_bytes: s.dataSize }));' ;;
    postgres) psql_db -At -c "SELECT json_build_object(
        'rows', (SELECT count(*) FROM inventory_events),
        'table_bytes', pg_table_size('inventory_events'),
        'index_bytes', pg_indexes_size('inventory_events'),
        'database_bytes', pg_database_size(current_database()))" ;;
    timescale) psql_db -At -c "SELECT json_build_object(
        'rows', (SELECT count(*) FROM inventory_events),
        'table_bytes', d.table_bytes + d.toast_bytes,
        'index_bytes', d.index_bytes,
        'chunks', (SELECT count(*) FROM show_chunks('inventory_events')),
        'database_bytes', pg_database_size(current_database()))
      FROM hypertable_detailed_size('inventory_events') d" ;;
  esac
}

stage() {                     # untimed: copy the load files to the SSD so the slow HDD isn't part of the timing
  rm -rf "$STAGE_DIR" && mkdir -p "$STAGE_DIR"
  cp "$src/$fmt"/*.gz "$STAGE_DIR"/
  files=("$STAGE_DIR"/*.gz)
}

median() {                    # median "1.0 3.0 2.0" -> 2.0
  tr ' ' '\n' <<<"$1" | grep . | sort -g \
    | awk '{ a[NR] = $1 } END { if (NR % 2) print a[(NR + 1) / 2]; else printf "%.2f\n", (a[NR / 2] + a[NR / 2 + 1]) / 2 }'
}
csv_list() { echo $1 | sed 's/ /, /g'; }     # "1 2 3 " -> "1, 2, 3"

echo "Loading $dataset into $variant ($engine, $image), $runs runs"
echo "→ preparing $fmt files (untimed: converted once and cached, then copied to the SSD)"
prepare
trap 'rm -rf "$STAGE_DIR"' EXIT
stage

peak_memory="" windows=()
for ((run = 1; run <= runs; run++)); do
  echo "── run $run of $runs"
  fresh_database
  find_cgroup
  run_start=$(now_ms)
  step setup create_schema
  step load bulk_load
  step indexes create_indexes
  if [[ $engine != mongo ]]; then step vacuum_analyze psql_db -c "VACUUM ANALYZE inventory_events"; fi
  if [[ $variant == T2 ]]; then step compression psql_db -f - < timescale/t2-compression.sql; fi
  windows+=("{\"from_ms\": $run_start, \"to_ms\": $(now_ms)}")
  # memory.peak: highest memory use of the container (database + its page cache) since it started this run
  [[ -n $CG && -r $CG/memory.peak ]] && peak_memory+="$(( $(cat "$CG/memory.peak") / 1000000 )) "
  sizes=$(measure | tail -1)
  rows=$(grep -o '"rows" *: *[0-9]*' <<<"$sizes" | grep -o '[0-9]*$')
  [[ "$rows" == "$expected" ]] || { echo "Row count mismatch: expected $expected, loaded $rows" >&2; exit 1; }
  echo "  $rows rows ✓"
done

# Tag the table with what's in it, for ./lab.sh compare-indexes (rows from parallel streams interleave on disk)
if [[ $engine != mongo ]]; then psql_db -c "COMMENT ON TABLE inventory_events IS 'dataset=$dataset jobs=$jobs'"; fi

container=$(docker compose ps -q "$engine")
read -r nano_cpus mem_bytes < <(docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' "$container")
digest=$(docker image inspect -f '{{index .RepoDigests 0}}' "$image")
fields=(seconds cpu_seconds avg_cpu_cores disk_read_mb disk_write_mb cpu_throttle_events)
steps_json=() total_s=0 total_cpu=0
for name in "${step_order[@]}"; do
  parts=()
  for f in "${fields[@]}"; do parts+=("\"$f\": $(median "${metric[$name.$f]}")"); done
  parts+=("\"seconds_all_runs\": [$(csv_list "${metric[$name.seconds]}")]")
  steps_json+=("    \"$name\": {$(IFS=,; echo "${parts[*]}" | sed 's/,"/, "/g')}")
  total_s=$(awk -v a="$total_s" -v b="$(median "${metric[$name.seconds]}")" 'BEGIN { printf "%.1f", a + b }')
  total_cpu=$(awk -v a="$total_cpu" -v b="$(median "${metric[$name.cpu_seconds]}")" 'BEGIN { printf "%.1f", a + b }')
done
load_s=$(median "${metric[load.seconds]}")

mkdir -p results/load
{
  echo "{"
  echo "  \"variant\": \"$variant\", \"engine\": \"$engine\", \"image\": \"$digest\","
  echo "  \"dataset\": \"$dataset\", \"events\": $expected,"
  echo "  \"cpus\": $(awk -v n="$nano_cpus" 'BEGIN { print n / 1e9 }'), \"memory_gb\": $(awk -v b="$mem_bytes" 'BEGIN { print b / 2^30 }'),"
  echo "  \"jobs\": $jobs$([[ $engine == timescale ]] && echo ", \"chunk_days\": $chunk_days"), \"runs\": $runs,"
  echo "  \"note\": \"medians over the runs; CPU, disk and memory are the database container's own (load clients excluded)\","
  echo "  \"seconds_to_ready\": $total_s,"
  echo "  \"cpu_seconds_to_ready\": $total_cpu,"
  echo "  \"load_events_per_second\": $(awk -v n="$expected" -v s="$load_s" 'BEGIN { printf "%d", n / s }'),"
  echo "  \"cooling_profile\": \"$(cat /sys/firmware/acpi/platform_profile 2>/dev/null || echo unknown)\","
  echo "  \"peak_memory_mb\": $([[ -n $peak_memory ]] && median "$peak_memory" || echo null),"
  echo "  \"steps\": {"
  (IFS=$'\n'; echo "${steps_json[*]}" | sed '$!s/$/,/')
  echo "  },"
  echo "  \"sizes\": $sizes,"
  echo "  \"windows\": [$(IFS=,; echo "${windows[*]}" | sed 's/},{/}, {/g')],"
  echo "  \"date\": \"$(date -u +%F)\""
  echo "}"
} > "$out"

cat "$out"
echo "Saved $out. The database stays up for benchmarking (./lab.sh down to stop it)."
echo "Grafana: the 'windows' above are each run's time range (ms since 1970) for the dashboards."
