#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SRC_DIR="$ROOT_DIR/src"
OUT_BASE_DIR="$ROOT_DIR/.tmp/bench"
mkdir -p "$OUT_BASE_DIR"

TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
RUN_DIR="${RUN_DIR:-$OUT_BASE_DIR/run_${TIMESTAMP}}"
LOG_DIR="$RUN_DIR/logs"
PROM_DIR="$RUN_DIR/prom"
mkdir -p "$LOG_DIR" "$PROM_DIR"

BASE_URLS="${BASE_URLS:-http://127.0.0.1:8000,http://127.0.0.1:8001,http://127.0.0.1:8002}"
WS_URLS="${WS_URLS:-ws://127.0.0.1:8000,ws://127.0.0.1:8001,ws://127.0.0.1:8002}"

LIMIT="${LIMIT:-100}"
USER_POOL="${USER_POOL:-100000}"
DEFAULT_ROOMS="${DEFAULT_ROOMS:-500}"
ROOM_STRIPES="${ROOM_STRIPES:-8}"
UPDATE_WORKERS="${UPDATE_WORKERS:-0}"
UPDATE_QUEUE_SIZE="${UPDATE_QUEUE_SIZE:-0}"
LOADGEN_HTTP_TIMEOUT="${LOADGEN_HTTP_TIMEOUT:-2s}"
WS_CONNECT_RAMP="${WS_CONNECT_RAMP:-10s}"
WS_RETRY_DELAY="${WS_RETRY_DELAY:-250ms}"
WS_DIAL_TIMEOUT="${WS_DIAL_TIMEOUT:-5s}"

ENABLE_PROM_SNAPSHOT="${ENABLE_PROM_SNAPSHOT:-1}"
PROM_URL="${PROM_URL:-http://127.0.0.1:9090}"

MAX_UPDATE_ERROR_RATE="${MAX_UPDATE_ERROR_RATE:-0.01}"
MAX_WS_ERROR_RATE="${MAX_WS_ERROR_RATE:-0.01}"
MAX_P95_MS="${MAX_P95_MS:-500}"

BASELINE_MODE="${BASELINE_MODE:-mixed}"
BASELINE_CLIENTS="${BASELINE_CLIENTS:-1000}"
BASELINE_RPS="${BASELINE_RPS:-1000}"
BASELINE_DURATION="${BASELINE_DURATION:-60s}"
BASELINE_ROOMS="${BASELINE_ROOMS:-$DEFAULT_ROOMS}"

STRESS_MODE="${STRESS_MODE:-mixed}"
STRESS_CLIENTS="${STRESS_CLIENTS:-3000}"
STRESS_RPS="${STRESS_RPS:-3000}"
STRESS_DURATION="${STRESS_DURATION:-120s}"
STRESS_ROOMS="${STRESS_ROOMS:-$DEFAULT_ROOMS}"

SPIKE_MODE="${SPIKE_MODE:-hot-room}"
SPIKE_CLIENTS="${SPIKE_CLIENTS:-5000}"
SPIKE_RPS="${SPIKE_RPS:-6000}"
SPIKE_DURATION="${SPIKE_DURATION:-90s}"
SPIKE_ROOMS="${SPIKE_ROOMS:-100}"
SPIKE_HOT_ROOM_RATIO="${SPIKE_HOT_ROOM_RATIO:-0.90}"

SOAK_MODE="${SOAK_MODE:-mixed}"
SOAK_CLIENTS="${SOAK_CLIENTS:-2500}"
SOAK_RPS="${SOAK_RPS:-2500}"
SOAK_DURATION="${SOAK_DURATION:-15m}"
SOAK_ROOMS="${SOAK_ROOMS:-$DEFAULT_ROOMS}"

CSV_FILE="$RUN_DIR/results.csv"
REPORT_FILE="$RUN_DIR/report.md"
LOADGEN_BIN="$RUN_DIR/loadgen"

echo "case_name,mode,clients,rps,duration,rooms,updates_per_sec,ws_msgs_per_sec,p50_ms,p95_ms,p99_ms,update_error_rate,ws_error_rate,pass" >"$CSV_FILE"

trim() {
  local v="${1:-}"
  echo "$v" | awk '{$1=$1;print}'
}

num_or_zero() {
  local raw="${1:-}"
  raw="$(trim "$raw")"
  if [[ -z "$raw" ]]; then
    echo "0"
    return
  fi
  echo "$raw"
}

extract_value() {
  local output="$1"
  local pattern="$2"
  local value
  value="$(echo "$output" | grep -Eo "${pattern}" | tail -1 | cut -d= -f2 || true)"
  num_or_zero "$value"
}

is_leq() {
  local value="$1"
  local threshold="$2"
  awk -v v="$value" -v t="$threshold" 'BEGIN { if (v <= t) print 1; else print 0 }'
}

collect_prom_query() {
  local name="$1"
  local expr="$2"
  curl -fsS -G "$PROM_URL/api/v1/query" \
    --data-urlencode "query=${expr}" \
    >"$PROM_DIR/${name}.json" || true
}

collect_raw_metrics_dump() {
  local prefix="$1"
  IFS=',' read -r -a bases <<<"$BASE_URLS"
  local idx=0
  for base in "${bases[@]}"; do
    idx=$((idx + 1))
    base="$(echo "$base" | xargs)"
    base="${base%/}"
    curl -fsS "${base}/metrics" >"$PROM_DIR/${prefix}_node${idx}.prom" || true
  done
}

collect_prom_snapshot() {
  local prefix="$1"
  collect_prom_query "${prefix}_active_ws" 'sum(active_ws_connections)'
  collect_prom_query "${prefix}_updates_rate" 'sum(rate(score_updates_total[1m]))'
  collect_prom_query "${prefix}_pubsub_rate" 'sum(rate(pubsub_messages_total[1m]))'
  collect_prom_query "${prefix}_forward_rate" 'sum(rate(forwarded_requests_total[1m]))'
  collect_prom_query "${prefix}_update_avg_ms" 'avg(score_update_latency_avg_ms)'
  collect_prom_query "${prefix}_broadcast_avg_ms" 'avg(broadcast_latency_avg_ms)'
  collect_prom_query "${prefix}_dropped_rate" 'sum(rate(events_dropped_total[1m]))'
  collect_prom_query "${prefix}_ws_write_error_rate" 'sum(rate(websocket_write_errors_total[1m]))'
  collect_prom_query "${prefix}_slow_client_rate" 'sum(rate(slow_clients_closed_total[1m]))'
}

build_loadgen() {
  echo "Building loadgen binary..."
  (
    cd "$SRC_DIR"
    go build -o "$LOADGEN_BIN" ./cmd/loadgen
  )
}

run_case() {
  local case_name="$1"
  local mode="$2"
  local clients="$3"
  local rps="$4"
  local duration="$5"
  local rooms="$6"
  local hot_room_ratio="${7:-}"

  echo "=== ${case_name} ==="
  echo "mode=${mode} clients=${clients} rps=${rps} duration=${duration} rooms=${rooms}"

  if [[ "$ENABLE_PROM_SNAPSHOT" == "1" ]]; then
    collect_prom_snapshot "${case_name}_before"
    collect_raw_metrics_dump "${case_name}_before"
  fi

  local log_file="$LOG_DIR/${case_name}.log"
  local -a cmd=(
    "$LOADGEN_BIN"
    -mode "$mode"
    -base-urls "$BASE_URLS"
    -ws-urls "$WS_URLS"
    -rooms "$rooms"
    -room-stripes "$ROOM_STRIPES"
    -clients "$clients"
    -rps "$rps"
    -duration "$duration"
    -limit "$LIMIT"
    -user-pool "$USER_POOL"
    -http-timeout "$LOADGEN_HTTP_TIMEOUT"
    -update-workers "$UPDATE_WORKERS"
    -update-queue-size "$UPDATE_QUEUE_SIZE"
    -ws-connect-ramp "$WS_CONNECT_RAMP"
    -ws-retry-delay "$WS_RETRY_DELAY"
    -ws-dial-timeout "$WS_DIAL_TIMEOUT"
  )
  if [[ -n "$hot_room_ratio" ]]; then
    cmd+=(-hot-room-ratio "$hot_room_ratio")
  fi

  set +e
  local output
  output="$("${cmd[@]}")"
  local exit_code=$?
  set -e

  echo "$output" | tee "$log_file" >/dev/null

  if [[ "$ENABLE_PROM_SNAPSHOT" == "1" ]]; then
    collect_prom_snapshot "${case_name}_after"
    collect_raw_metrics_dump "${case_name}_after"
  fi

  if [[ $exit_code -ne 0 ]]; then
    echo "loadgen failed for case=${case_name} exit=${exit_code}"
    echo "${case_name},${mode},${clients},${rps},${duration},${rooms},0,0,0,999999,999999,1,1,0" >>"$CSV_FILE"
    return 1
  fi

  local updates_sent update_errors ws_connected ws_errors
  local updates_per_sec ws_msgs_per_sec p50 p95 p99
  updates_sent="$(extract_value "$output" 'updates_sent=[0-9]+')"
  update_errors="$(extract_value "$output" 'update_errors=[0-9]+')"
  ws_connected="$(extract_value "$output" 'ws_connected=[0-9]+')"
  ws_errors="$(extract_value "$output" 'ws_errors=[0-9]+')"
  updates_per_sec="$(extract_value "$output" 'updates_per_sec=[0-9]+(\.[0-9]+)?')"
  ws_msgs_per_sec="$(extract_value "$output" 'ws_msgs_per_sec=[0-9]+(\.[0-9]+)?')"
  p50="$(extract_value "$output" 'update_to_ws_latency_ms_p50=[0-9]+(\.[0-9]+)?')"
  p95="$(extract_value "$output" 'update_to_ws_latency_ms_p95=[0-9]+(\.[0-9]+)?')"
  p99="$(extract_value "$output" 'update_to_ws_latency_ms_p99=[0-9]+(\.[0-9]+)?')"

  local update_error_rate ws_error_rate
  update_error_rate="$(awk -v s="$updates_sent" -v e="$update_errors" 'BEGIN { t=s+e; if (t==0) printf "1"; else printf "%.6f", e/t }')"
  ws_error_rate="$(awk -v c="$ws_connected" -v e="$ws_errors" 'BEGIN { t=c+e; if (t==0) printf "1"; else printf "%.6f", e/t }')"

  local ok_update ok_ws ok_p95 pass
  ok_update="$(is_leq "$update_error_rate" "$MAX_UPDATE_ERROR_RATE")"
  ok_ws="$(is_leq "$ws_error_rate" "$MAX_WS_ERROR_RATE")"
  ok_p95="$(is_leq "$p95" "$MAX_P95_MS")"

  pass=0
  if [[ "$ok_update" == "1" && "$ok_ws" == "1" && "$ok_p95" == "1" ]]; then
    pass=1
  fi

  echo "${case_name},${mode},${clients},${rps},${duration},${rooms},${updates_per_sec},${ws_msgs_per_sec},${p50},${p95},${p99},${update_error_rate},${ws_error_rate},${pass}" >>"$CSV_FILE"
  echo "case=${case_name} pass=${pass} updates/s=${updates_per_sec} ws_msg/s=${ws_msgs_per_sec} p95=${p95}ms update_err=${update_error_rate} ws_err=${ws_error_rate}"
}

build_report() {
  {
    echo "# Chatrix Load Test Report"
    echo
    echo "- Generated at: $(date)"
    echo "- Run directory: \`$RUN_DIR\`"
    echo "- Base URLs: \`$BASE_URLS\`"
    echo "- WS URLs: \`$WS_URLS\`"
    echo "- Thresholds: update_err<=${MAX_UPDATE_ERROR_RATE}, ws_err<=${MAX_WS_ERROR_RATE}, p95<=${MAX_P95_MS}ms"
    echo
    echo "## Results"
    echo
    echo "| Case | Mode | Clients | RPS | Duration | Rooms | updates/s | ws msg/s | p50 ms | p95 ms | p99 ms | update err | ws err | pass |"
    echo "|---|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---|"
    tail -n +2 "$CSV_FILE" | while IFS=',' read -r case_name mode clients rps duration rooms updates_per_sec ws_msgs_per_sec p50 p95 p99 update_error_rate ws_error_rate pass; do
      printf "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n" \
        "$case_name" "$mode" "$clients" "$rps" "$duration" "$rooms" "$updates_per_sec" "$ws_msgs_per_sec" "$p50" "$p95" "$p99" "$update_error_rate" "$ws_error_rate" "$pass"
    done

    echo
    echo "## Best Stable Case"
    local best_line
    best_line="$(awk -F, 'NR>1 && $14=="1" { if ($7+0 > max) { max=$7+0; best=$0 } } END { print best }' "$CSV_FILE")"
    if [[ -n "$best_line" ]]; then
      IFS=',' read -r case_name mode clients rps duration rooms updates_per_sec ws_msgs_per_sec p50 p95 p99 update_error_rate ws_error_rate pass <<<"$best_line"
      echo
      echo "- case: \`$case_name\`"
      echo "- mode: \`$mode\`"
      echo "- clients: \`$clients\`"
      echo "- rps: \`$rps\`"
      echo "- updates/s: \`$updates_per_sec\`"
      echo "- ws msg/s: \`$ws_msgs_per_sec\`"
      echo "- p95: \`$p95 ms\`"
      echo "- p99: \`$p99 ms\`"
    else
      echo
      echo "No case passed SLO thresholds."
    fi

    echo
    echo "## Artifacts"
    echo
    echo "- Raw logs: \`$LOG_DIR\`"
    echo "- CSV: \`$CSV_FILE\`"
    if [[ "$ENABLE_PROM_SNAPSHOT" == "1" ]]; then
      echo "- Prometheus + metrics snapshots: \`$PROM_DIR\`"
    fi
  } >"$REPORT_FILE"
}

echo "Output directory: $RUN_DIR"
build_loadgen

failed_cases=0
if ! run_case "baseline" "$BASELINE_MODE" "$BASELINE_CLIENTS" "$BASELINE_RPS" "$BASELINE_DURATION" "$BASELINE_ROOMS"; then
  failed_cases=$((failed_cases + 1))
fi
if ! run_case "stress" "$STRESS_MODE" "$STRESS_CLIENTS" "$STRESS_RPS" "$STRESS_DURATION" "$STRESS_ROOMS"; then
  failed_cases=$((failed_cases + 1))
fi
if ! run_case "spike" "$SPIKE_MODE" "$SPIKE_CLIENTS" "$SPIKE_RPS" "$SPIKE_DURATION" "$SPIKE_ROOMS" "$SPIKE_HOT_ROOM_RATIO"; then
  failed_cases=$((failed_cases + 1))
fi
if ! run_case "soak" "$SOAK_MODE" "$SOAK_CLIENTS" "$SOAK_RPS" "$SOAK_DURATION" "$SOAK_ROOMS"; then
  failed_cases=$((failed_cases + 1))
fi

build_report

echo
echo "Done."
echo "CSV: $CSV_FILE"
echo "Report: $REPORT_FILE"
echo "Logs: $LOG_DIR"
if [[ "$ENABLE_PROM_SNAPSHOT" == "1" ]]; then
  echo "Prom snapshots: $PROM_DIR"
fi
if [[ "$failed_cases" -gt 0 ]]; then
  echo "Failed cases: $failed_cases"
  exit 1
fi
