#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
SRC_DIR="$ROOT_DIR/src"
OUT_DIR="$ROOT_DIR/.tmp/bench"
mkdir -p "$OUT_DIR"

MODE="${MODE:-mixed}"
BASE_URLS="${BASE_URLS:-http://127.0.0.1:8000,http://127.0.0.1:8001,http://127.0.0.1:8002}"
WS_URLS="${WS_URLS:-ws://127.0.0.1:8000,ws://127.0.0.1:8001,ws://127.0.0.1:8002}"
ROOMS="${ROOMS:-100}"
ROOM_STRIPES="${ROOM_STRIPES:-8}"
LIMIT="${LIMIT:-100}"
USER_POOL="${USER_POOL:-100000}"
DURATION="${DURATION:-30s}"
UPDATE_WORKERS="${UPDATE_WORKERS:-0}"
UPDATE_QUEUE_SIZE="${UPDATE_QUEUE_SIZE:-0}"
LOADGEN_HTTP_TIMEOUT="${LOADGEN_HTTP_TIMEOUT:-2s}"
WS_CONNECT_RAMP="${WS_CONNECT_RAMP:-10s}"
WS_RETRY_DELAY="${WS_RETRY_DELAY:-250ms}"
WS_DIAL_TIMEOUT="${WS_DIAL_TIMEOUT:-5s}"

START_CLIENTS="${START_CLIENTS:-500}"
MAX_CLIENTS="${MAX_CLIENTS:-5000}"
STEP_CLIENTS="${STEP_CLIENTS:-500}"

START_RPS="${START_RPS:-500}"
MAX_RPS="${MAX_RPS:-10000}"
STEP_RPS="${STEP_RPS:-500}"

MAX_UPDATE_ERROR_RATE="${MAX_UPDATE_ERROR_RATE:-0.01}"
MAX_WS_ERROR_RATE="${MAX_WS_ERROR_RATE:-0.01}"
MAX_P95_MS="${MAX_P95_MS:-500}"

timestamp="$(date +%Y%m%d_%H%M%S)"
CSV_FILE="$OUT_DIR/sweep_${timestamp}.csv"
SUMMARY_FILE="$OUT_DIR/sweep_${timestamp}.txt"

echo "clients,rps,updates_per_sec,ws_msgs_per_sec,update_error_rate,ws_error_rate,p95_ms,pass" >"$CSV_FILE"

best_clients=0
best_rps=0
best_updates_per_sec=0
best_p95=0

number_or_zero() {
  local v="${1:-}"
  if [[ -z "$v" ]]; then
    echo "0"
  else
    echo "$v"
  fi
}

is_leq() {
  local value="$1"
  local threshold="$2"
  awk -v v="$value" -v t="$threshold" 'BEGIN { if (v <= t) print 1; else print 0 }'
}

need_ws_checks=1
need_update_checks=1
case "$MODE" in
  ws)
    need_update_checks=0
    ;;
  update)
    need_ws_checks=0
    ;;
esac

for ((clients=START_CLIENTS; clients<=MAX_CLIENTS; clients+=STEP_CLIENTS)); do
  echo "=== clients=$clients ==="
  for ((rps=START_RPS; rps<=MAX_RPS; rps+=STEP_RPS)); do
    echo "-- run: clients=$clients rps=$rps duration=$DURATION"
    run_log="$OUT_DIR/loadgen_c${clients}_r${rps}_${timestamp}.log"

    set +e
    output="$(
      cd "$SRC_DIR" && \
      go run ./cmd/loadgen \
        -mode "$MODE" \
        -base-urls "$BASE_URLS" \
        -ws-urls "$WS_URLS" \
        -rooms "$ROOMS" \
        -room-stripes "$ROOM_STRIPES" \
        -clients "$clients" \
        -rps "$rps" \
        -duration "$DURATION" \
        -limit "$LIMIT" \
        -user-pool "$USER_POOL" \
        -http-timeout "$LOADGEN_HTTP_TIMEOUT" \
        -update-workers "$UPDATE_WORKERS" \
        -update-queue-size "$UPDATE_QUEUE_SIZE" \
        -ws-connect-ramp "$WS_CONNECT_RAMP" \
        -ws-retry-delay "$WS_RETRY_DELAY" \
        -ws-dial-timeout "$WS_DIAL_TIMEOUT"
    )"
    exit_code=$?
    set -e

    echo "$output" | tee "$run_log" >/dev/null

    if [[ $exit_code -ne 0 ]]; then
      echo "loadgen failed for clients=$clients rps=$rps (exit=$exit_code)"
      echo "$clients,$rps,0,0,1,1,999999,0" >>"$CSV_FILE"
      break
    fi

    updates_sent="$(number_or_zero "$(echo "$output" | awk -F'[= ]+' '/updates_sent=/{print $2}' | tail -1)")"
    update_errors="$(number_or_zero "$(echo "$output" | awk -F'[= ]+' '/updates_sent=/{print $4}' | tail -1)")"
    ws_connected="$(number_or_zero "$(echo "$output" | awk -F'[= ]+' '/ws_connected=/{print $2}' | tail -1)")"
    ws_errors="$(number_or_zero "$(echo "$output" | awk -F'[= ]+' '/ws_connected=/{print $6}' | tail -1)")"
    updates_per_sec="$(number_or_zero "$(echo "$output" | awk -F= '/updates_per_sec=/{print $2}' | tail -1)")"
    ws_msgs_per_sec="$(number_or_zero "$(echo "$output" | awk -F= '/ws_msgs_per_sec=/{print $2}' | tail -1)")"
    p95_raw="$(echo "$output" | awk -F= '/update_to_ws_latency_ms_p95=/{print $2}' | tail -1)"
    if [[ -z "$p95_raw" ]]; then
      p95_ms="999999"
    else
      p95_ms="$p95_raw"
    fi

    update_error_rate="$(awk -v s="$updates_sent" -v e="$update_errors" 'BEGIN { t=s+e; if (t==0) printf "1"; else printf "%.6f", e/t }')"
    ws_error_rate="$(awk -v c="$ws_connected" -v e="$ws_errors" 'BEGIN { t=c+e; if (t==0) printf "1"; else printf "%.6f", e/t }')"

    if [[ "$need_update_checks" == "1" ]]; then
      ok_update="$(is_leq "$update_error_rate" "$MAX_UPDATE_ERROR_RATE")"
    else
      ok_update=1
    fi

    if [[ "$need_ws_checks" == "1" ]]; then
      ok_ws="$(is_leq "$ws_error_rate" "$MAX_WS_ERROR_RATE")"
      ok_p95="$(is_leq "$p95_ms" "$MAX_P95_MS")"
    else
      ok_ws=1
      ok_p95=1
      p95_ms=0
      ws_error_rate=0
    fi
    pass=0
    if [[ "$ok_update" == "1" && "$ok_ws" == "1" && "$ok_p95" == "1" ]]; then
      pass=1
    fi

    echo "$clients,$rps,$updates_per_sec,$ws_msgs_per_sec,$update_error_rate,$ws_error_rate,$p95_ms,$pass" >>"$CSV_FILE"

    if [[ "$pass" == "1" ]]; then
      best_clients="$clients"
      best_rps="$rps"
      best_updates_per_sec="$updates_per_sec"
      best_p95="$p95_ms"
      echo "PASS clients=$clients rps=$rps updates/s=$updates_per_sec p95=${p95_ms}ms"
    else
      echo "FAIL clients=$clients rps=$rps update_err=$update_error_rate ws_err=$ws_error_rate p95=${p95_ms}ms"
      break
    fi
  done
done

{
  echo "Benchmark finished at $(date)"
  echo "CSV: $CSV_FILE"
  if [[ "$best_rps" -gt 0 ]]; then
    echo "Best stable profile:"
    echo "  clients=$best_clients"
    echo "  rps=$best_rps"
    echo "  updates_per_sec=$best_updates_per_sec"
    echo "  p95_ms=$best_p95"
  else
    echo "No stable profile found with current thresholds."
  fi
} | tee "$SUMMARY_FILE"
