#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT_BASE_DIR="$ROOT_DIR/.tmp/bench"
mkdir -p "$OUT_BASE_DIR"

TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
AB_DIR="${AB_DIR:-$OUT_BASE_DIR/ab_redis_${TIMESTAMP}}"
mkdir -p "$AB_DIR"

BASE_URLS="${BASE_URLS:-http://127.0.0.1:8000,http://127.0.0.1:8001,http://127.0.0.1:8002}"
WS_URLS="${WS_URLS:-ws://127.0.0.1:8000,ws://127.0.0.1:8001,ws://127.0.0.1:8002}"

SHARED_DATA_ADDR="${SHARED_DATA_ADDR:-127.0.0.1:6379}"
SHARED_EVENT_ADDR="${SHARED_EVENT_ADDR:-127.0.0.1:6379}"
SPLIT_DATA_ADDR="${SPLIT_DATA_ADDR:-127.0.0.1:6379}"
SPLIT_EVENT_ADDR="${SPLIT_EVENT_ADDR:-127.0.0.1:6380}"

ENABLE_PROM_SNAPSHOT="${ENABLE_PROM_SNAPSHOT:-1}"
REPORT_FILE="$AB_DIR/ab_compare_report.md"

extract_best_passed_line() {
  local csv_file="$1"
  awk -F, 'NR>1 && $14=="1" { if ($7+0 > max) { max=$7+0; best=$0 } } END { print best }' "$csv_file"
}

run_topology() {
  local name="$1"
  local data_addr="$2"
  local event_addr="$3"
  local run_dir="$AB_DIR/$name"
  local log_file="$AB_DIR/${name}.runner.log"

  echo "=== topology=${name} data=${data_addr} event=${event_addr} ===" | tee -a "$log_file"
  "$ROOT_DIR/scripts/local_cluster.sh" stop >/dev/null 2>&1 || true

  CHATRIX_REDIS_DATA_ADDR="$data_addr" \
  CHATRIX_REDIS_EVENT_ADDR="$event_addr" \
  "$ROOT_DIR/scripts/local_cluster.sh" start | tee -a "$log_file"

  set +e
  CHATRIX_REDIS_DATA_ADDR="$data_addr" \
  CHATRIX_REDIS_EVENT_ADDR="$event_addr" \
  BASE_URLS="$BASE_URLS" \
  WS_URLS="$WS_URLS" \
  ENABLE_PROM_SNAPSHOT="$ENABLE_PROM_SNAPSHOT" \
  RUN_DIR="$run_dir" \
  "$ROOT_DIR/scripts/benchmark/loadtest_step_by_step.sh" | tee -a "$log_file"
  local run_exit=$?
  set -e

  "$ROOT_DIR/scripts/local_cluster.sh" stop >/dev/null 2>&1 || true
  echo "$run_exit" >"$AB_DIR/${name}.exitcode"
}

echo "Preparing redis containers..."
docker compose -f "$ROOT_DIR/docker-compose.yml" up -d redis redis_event >/dev/null

run_topology "shared" "$SHARED_DATA_ADDR" "$SHARED_EVENT_ADDR"
run_topology "split" "$SPLIT_DATA_ADDR" "$SPLIT_EVENT_ADDR"

shared_csv="$AB_DIR/shared/results.csv"
split_csv="$AB_DIR/split/results.csv"

shared_best="$(extract_best_passed_line "$shared_csv")"
split_best="$(extract_best_passed_line "$split_csv")"

{
  echo "# Redis Topology A/B Report"
  echo
  echo "- Generated at: $(date)"
  echo "- Output directory: \`$AB_DIR\`"
  echo "- Shared topology: data=\`$SHARED_DATA_ADDR\`, event=\`$SHARED_EVENT_ADDR\`"
  echo "- Split topology: data=\`$SPLIT_DATA_ADDR\`, event=\`$SPLIT_EVENT_ADDR\`"
  echo
  echo "## Best Stable Cases"
  echo
  echo "| Topology | Case | Mode | Clients | RPS | updates/s | ws msg/s | p95 ms | p99 ms | update err | ws err |"
  echo "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|"
  if [[ -n "$shared_best" ]]; then
    IFS=',' read -r case_name mode clients rps duration rooms updates_per_sec ws_msgs_per_sec p50 p95 p99 update_error_rate ws_error_rate pass <<<"$shared_best"
    echo "| shared | $case_name | $mode | $clients | $rps | $updates_per_sec | $ws_msgs_per_sec | $p95 | $p99 | $update_error_rate | $ws_error_rate |"
  else
    echo "| shared | n/a | n/a | 0 | 0 | 0 | 0 | 0 | 0 | 1 | 1 |"
  fi
  if [[ -n "$split_best" ]]; then
    IFS=',' read -r case_name mode clients rps duration rooms updates_per_sec ws_msgs_per_sec p50 p95 p99 update_error_rate ws_error_rate pass <<<"$split_best"
    echo "| split | $case_name | $mode | $clients | $rps | $updates_per_sec | $ws_msgs_per_sec | $p95 | $p99 | $update_error_rate | $ws_error_rate |"
  else
    echo "| split | n/a | n/a | 0 | 0 | 0 | 0 | 0 | 0 | 1 | 1 |"
  fi

  echo
  echo "## Delta (split vs shared)"
  if [[ -n "$shared_best" && -n "$split_best" ]]; then
    IFS=',' read -r _ _ _ _ _ _ shared_updates _ _ shared_p95 shared_p99 _ _ _ <<<"$shared_best"
    IFS=',' read -r _ _ _ _ _ _ split_updates _ _ split_p95 split_p99 _ _ _ <<<"$split_best"
    updates_delta_pct="$(awk -v a="$shared_updates" -v b="$split_updates" 'BEGIN { if (a==0) print 0; else printf "%.2f", ((b-a)/a)*100 }')"
    p95_delta_pct="$(awk -v a="$shared_p95" -v b="$split_p95" 'BEGIN { if (a==0) print 0; else printf "%.2f", ((b-a)/a)*100 }')"
    p99_delta_pct="$(awk -v a="$shared_p99" -v b="$split_p99" 'BEGIN { if (a==0) print 0; else printf "%.2f", ((b-a)/a)*100 }')"
    echo
    echo "- updates/s delta: \`${updates_delta_pct}%\` (positive means split is better)"
    echo "- p95 delta: \`${p95_delta_pct}%\` (negative means split is better)"
    echo "- p99 delta: \`${p99_delta_pct}%\` (negative means split is better)"
  else
    echo
    echo "Insufficient stable data to compute delta."
  fi

  echo
  echo "## Artifacts"
  echo
  echo "- shared run dir: \`$AB_DIR/shared\`"
  echo "- split run dir: \`$AB_DIR/split\`"
  echo "- runner logs: \`$AB_DIR/shared.runner.log\`, \`$AB_DIR/split.runner.log\`"
} >"$REPORT_FILE"

echo "A/B completed."
echo "Report: $REPORT_FILE"

