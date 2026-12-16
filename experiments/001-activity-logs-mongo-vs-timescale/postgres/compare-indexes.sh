#!/usr/bin/env bash
# B-tree vs BRIN on created_at, measured on the P1 table that's already loaded (./lab.sh load P1 first).
#
#   ./lab.sh compare-indexes [--runs N] [--day YYYY-MM-DD] [--cluster]
#
#   --runs      build each index N times and report the median (default 3)
#   --day       the day Q8 reads: every event on it, across all stores (default 2026-11-27, Black Friday)
#   --cluster   first rewrite the table sorted by created_at (CLUSTER), so rows sit on disk in time order.
#               This changes P1 for good: reload it (./lab.sh load P1) before benchmarking P1 itself.
#
# For each option (no extra index, B-tree, BRIN): build time, index size, and what Q8 has to read
# (EXPLAIN ANALYZE BUFFERS: pages touched out of the whole table). Also how ordered created_at is on disk
# (pg_stats correlation: 1 = in time order, 0 = random). Q8 latency (p50/p95/p99) comes from the benchmark
# runner; this measures what each index costs and how much reading it saves.
# Writes results/indexes/P1-<dataset>-<order>.json, where order is how the rows got onto disk:
# jobs2 (2 parallel load streams), jobs1 (one stream) or clustered. P1 is left as it was (minus --cluster).
set -euo pipefail
cd "$(dirname "$0")/.."

usage() { sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; exit 1; }

runs=3 day=2026-11-27 cluster=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --runs) runs="$2"; shift 2 ;;
    --day) day="$2"; shift 2 ;;
    --cluster) cluster=1; shift ;;
    *) usage ;;
  esac
done
[[ $day =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo "--day must look like 2026-11-27" >&2; exit 1; }
[[ $runs =~ ^[1-9][0-9]*$ ]] || { echo "--runs must be a positive number" >&2; exit 1; }

psql_db() { docker compose exec -T -e PGOPTIONS='-c client_min_messages=warning' postgres \
              psql -q -X -U postgres -d potato -v ON_ERROR_STOP=1 "$@"; }
now_ms()  { echo $(( $(date +%s%N) / 1000000 )); }
secs()    { awk -v ms="$1" 'BEGIN { printf "%.1f", ms / 1000 }'; }
median()  {                   # median "1.0 3.0 2.0" -> 2.0
  tr ' ' '\n' <<<"$1" | grep . | sort -g \
    | awk '{ a[NR] = $1 } END { printf "%.1f", (NR % 2) ? a[(NR + 1) / 2] : (a[NR / 2] + a[NR / 2 + 1]) / 2 }'
}

[[ -n $(docker compose --profile postgres ps -q postgres 2>/dev/null) ]] \
  || { echo "Postgres isn't running. Load P1 first: ./lab.sh load P1" >&2; exit 1; }
note=$(psql_db -At -c "SELECT obj_description('inventory_events'::regclass)" 2>/dev/null || true)
dataset=$(sed -n 's/.*dataset=\([^ ]*\).*/\1/p' <<<"$note")
jobs=$(sed -n 's/.*jobs=\([0-9]*\).*/\1/p' <<<"$note")
[[ -n $dataset && -n $jobs ]] || { echo "No loaded P1 table found. Run: ./lab.sh load P1" >&2; exit 1; }

trap 'psql_db -c "DROP INDEX IF EXISTS cmp_created_at, cmp_cluster" >/dev/null 2>&1 || true' EXIT

if (( cluster )) && [[ $note != *clustered* ]]; then
  echo "→ sorting the table by created_at with CLUSTER (untimed, rewrites the table and its indexes)"
  psql_db -c "CREATE INDEX cmp_cluster ON inventory_events (created_at)" \
          -c "CLUSTER inventory_events USING cmp_cluster" \
          -c "DROP INDEX cmp_cluster" \
          -c "COMMENT ON TABLE inventory_events IS '$note clustered'"
  note="$note clustered"
fi
order="jobs$jobs"
[[ $note == *clustered* ]] && order=clustered
echo "B-tree vs BRIN on $dataset, rows ordered: $order"

psql_db -c "DROP INDEX IF EXISTS cmp_created_at" -c "ANALYZE inventory_events"
read -r correlation table_pages < <(psql_db -At -F ' ' -c "
  SELECT round(s.correlation::numeric, 4), c.relpages
  FROM pg_stats s, pg_class c
  WHERE s.schemaname = 'public' AND s.tablename = 'inventory_events' AND s.attname = 'created_at'
    AND c.oid = 'inventory_events'::regclass")
echo "  created_at correlation $correlation, table $table_pages pages"

q8() {                        # prints one JSON object: how Q8 ran with whatever index exists right now
  psql_db -At <<SQL | tail -1
CREATE FUNCTION pg_temp.q8() RETURNS jsonb LANGUAGE plpgsql AS \$\$
DECLARE plan jsonb;
BEGIN
  EXECUTE \$q\$EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
    SELECT * FROM inventory_events
    WHERE created_at >= timestamptz '$day 00:00+00'
      AND created_at <  timestamptz '$day 00:00+00' + interval '1 day'\$q\$ INTO plan;
  RETURN plan->0;
END \$\$;
SELECT pg_temp.q8();          -- warm-up; the second run is the one reported
SELECT jsonb_build_object(
  'plan', (SELECT string_agg(t #>> '{}', ' > ')
           FROM jsonb_path_query(e->'Plan', 'strict \$.**."Node Type"') t),
  'rows', (e->'Plan'->>'Actual Rows')::bigint,
  'pages_touched', (e->'Plan'->>'Shared Hit Blocks')::bigint + (e->'Plan'->>'Shared Read Blocks')::bigint,
  'ms_one_warm_run', round((e->>'Execution Time')::numeric, 1))
FROM (SELECT pg_temp.q8() AS e) x;
SQL
}

declare -A build_runs=() index_bytes=() q8_result=()
echo "→ none: Q8 without an index on created_at"
q8_result[none]=$(q8)
echo "  ${q8_result[none]}"

for kind in btree brin; do
  using=""; [[ $kind == brin ]] && using="USING brin"
  for ((run = 1; run <= runs; run++)); do
    psql_db -c "DROP INDEX IF EXISTS cmp_created_at"
    t0=$(now_ms)
    psql_db -c "CREATE INDEX cmp_created_at ON inventory_events $using (created_at)"
    build_runs[$kind]+="$(secs $(( $(now_ms) - t0 ))) "
  done
  index_bytes[$kind]=$(psql_db -At -c "SELECT pg_relation_size('cmp_created_at')")
  q8_result[$kind]=$(q8)
  psql_db -c "DROP INDEX cmp_created_at"
  echo "→ $kind: built in $(median "${build_runs[$kind]}") s (median of $runs), ${index_bytes[$kind]} bytes"
  echo "  ${q8_result[$kind]}"
done

image=$(docker compose --profile postgres config --images | head -1)
digest=$(docker image inspect -f '{{index .RepoDigests 0}}' "$image")
index_json() {                # index_json KIND
  echo "{\"build_seconds_median\": $(median "${build_runs[$1]}"), \"build_seconds_all_runs\": [$(echo ${build_runs[$1]} | sed 's/ /, /g')], \"index_bytes\": ${index_bytes[$1]}, \"q8\": ${q8_result[$1]}}"
}
mkdir -p results/indexes
out="results/indexes/P1-$dataset-$order.json"
{
  echo "{"
  echo "  \"variant\": \"P1\", \"image\": \"$digest\", \"dataset\": \"$dataset\","
  echo "  \"row_order\": \"$order\", \"created_at_correlation\": $correlation, \"table_pages\": $table_pages,"
  echo "  \"q8_day\": \"$day\", \"runs\": $runs,"
  echo "  \"none\": {\"q8\": ${q8_result[none]}},"
  echo "  \"btree\": $(index_json btree),"
  echo "  \"brin\": $(index_json brin),"
  echo "  \"date\": \"$(date -u +%F)\""
  echo "}"
} > "$out"

cat "$out"
echo "Saved $out."
