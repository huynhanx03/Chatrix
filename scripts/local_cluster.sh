#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_DIR="$ROOT_DIR/src"
STATE_DIR="$ROOT_DIR/.tmp/chatrix"
LOG_DIR="$STATE_DIR/logs"
CFG_PATH="config/cluster_3nodes.yaml"

mkdir -p "$LOG_DIR"

nodes=("node-a:8000" "node-b:8001" "node-c:8002")

start_node() {
  local node_id="$1"
  local port="$2"
  local pid_file="$STATE_DIR/${node_id}.pid"
  local log_file="$LOG_DIR/${node_id}.log"

  if [[ -f "$pid_file" ]]; then
    local old_pid
    old_pid="$(cat "$pid_file")"
    if kill -0 "$old_pid" 2>/dev/null; then
      echo "$node_id already running (pid=$old_pid)"
      return
    fi
  fi

  (
    cd "$SRC_DIR"
    CHATRIX_NODE_ID="$node_id" CHATRIX_HTTP_PORT="$port" nohup go run ./cmd/server -config "$CFG_PATH" >"$log_file" 2>&1 &
    echo $! >"$pid_file"
  )
  echo "started $node_id on :$port"
}

stop_node() {
  local node_id="$1"
  local pid_file="$STATE_DIR/${node_id}.pid"
  if [[ ! -f "$pid_file" ]]; then
    echo "$node_id is not running"
    return
  fi

  local pid
  pid="$(cat "$pid_file")"
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" || true
    for _ in {1..30}; do
      if ! kill -0 "$pid" 2>/dev/null; then
        break
      fi
      sleep 0.2
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" || true
    fi
    echo "stopped $node_id (pid=$pid)"
  else
    echo "$node_id pid file found but process not running"
  fi
  rm -f "$pid_file"
}

health_check() {
  local port="$1"
  local url="http://127.0.0.1:${port}/healthz"
  for _ in {1..60}; do
    if curl -sf "$url" >/dev/null; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

start_all() {
  for entry in "${nodes[@]}"; do
    IFS=":" read -r node_id port <<<"$entry"
    start_node "$node_id" "$port"
  done

  for entry in "${nodes[@]}"; do
    IFS=":" read -r node_id port <<<"$entry"
    if health_check "$port"; then
      echo "$node_id healthy on :$port"
    else
      echo "ERROR: $node_id failed health check on :$port"
      exit 1
    fi
  done
}

stop_all() {
  for entry in "${nodes[@]}"; do
    IFS=":" read -r node_id _ <<<"$entry"
    stop_node "$node_id"
  done
}

status_all() {
  for entry in "${nodes[@]}"; do
    IFS=":" read -r node_id port <<<"$entry"
    pid_file="$STATE_DIR/${node_id}.pid"
    if [[ -f "$pid_file" ]]; then
      pid="$(cat "$pid_file")"
      if kill -0 "$pid" 2>/dev/null; then
        echo "$node_id RUNNING pid=$pid port=$port"
      else
        echo "$node_id STALE_PID pid=$pid port=$port"
      fi
    else
      echo "$node_id STOPPED port=$port"
    fi
  done
  echo "logs: $LOG_DIR"
}

case "${1:-}" in
start)
  start_all
  ;;
stop)
  stop_all
  ;;
restart)
  stop_all
  start_all
  ;;
status)
  status_all
  ;;
*)
  echo "Usage: $0 {start|stop|restart|status}"
  exit 1
  ;;
esac

