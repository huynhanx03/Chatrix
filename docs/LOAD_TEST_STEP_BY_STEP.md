# Chatrix Load Test Step-by-Step

This guide helps you measure:
- max stable throughput (updates/s, ws msg/s)
- latency (`p50/p95/p99` update -> websocket snapshot)
- failure behavior (update/ws error rate, dropped events)

Runtime note:
- WebSocket now pushes lightweight `leaderboard.score_delta` events in realtime.
- Full `leaderboard.snapshot` is still sent on connect and periodic sync.

It uses what the project already has:
- local 3-node cluster (`make run-cluster`)
- monitoring stack (`make monitor-up`)
- loadgen (`src/cmd/loadgen`)
- phased benchmark script (`scripts/benchmark/loadtest_step_by_step.sh`)

## 1) Prerequisites

Required:
- Go 1.26+
- Docker + Docker Compose
- `curl`

Check quickly:

```bash
go version
docker version
docker compose version
```

## 2) Start Runtime + Monitoring

From repo root:

```bash
make docker-up
make run-cluster
make monitor-up
```

If port `3000` is busy on your machine:

```bash
GRAFANA_PORT=3300 make monitor-up
```

Validate app nodes:

```bash
curl -sf http://127.0.0.1:8000/healthz
curl -sf http://127.0.0.1:8001/healthz
curl -sf http://127.0.0.1:8002/healthz
```

Open dashboards:
- Prometheus: http://127.0.0.1:9090
- Grafana: http://127.0.0.1:3000 (`admin/admin`)
- Dashboard: `Chatrix Overview`

## 3) Smoke Test First (30s)

```bash
cd src
go run ./cmd/loadgen \
  -mode mixed \
  -base-urls "http://127.0.0.1:8000,http://127.0.0.1:8001,http://127.0.0.1:8002" \
  -ws-urls "ws://127.0.0.1:8000,ws://127.0.0.1:8001,ws://127.0.0.1:8002" \
  -ws-connect-ramp 10s \
  -ws-retry-delay 250ms \
  -ws-dial-timeout 5s \
  -room-stripes 8 \
  -clients 500 \
  -rps 500 \
  -update-workers 32 \
  -update-queue-size 2048 \
  -rooms 100 \
  -duration 30s
cd ..
```

If this fails, fix runtime first before full benchmark.

## 4) Run Phased Load Test (Recommended)

From repo root:

```bash
make loadtest-step
```

Default phases:
- `baseline`: 1000 clients, 1000 rps, 60s
- `stress`: 3000 clients, 3000 rps, 120s
- `spike` (`hot-room`): 5000 clients, 6000 rps, 90s
- `soak`: 2500 clients, 2500 rps, 15m

Artifacts are saved in:
- `.tmp/bench/run_<timestamp>/results.csv`
- `.tmp/bench/run_<timestamp>/report.md`
- `.tmp/bench/run_<timestamp>/logs/*.log`
- `.tmp/bench/run_<timestamp>/prom/*` (PromQL + raw `/metrics` snapshots)

## 5) Customize Test Profile

Use env vars to tune before running:

```bash
BASELINE_CLIENTS=1500 \
BASELINE_RPS=1500 \
STRESS_CLIENTS=4000 \
STRESS_RPS=4000 \
SOAK_DURATION=30m \
MAX_P95_MS=300 \
MAX_UPDATE_ERROR_RATE=0.005 \
MAX_WS_ERROR_RATE=0.005 \
UPDATE_WORKERS=128 \
UPDATE_QUEUE_SIZE=8192 \
LOADGEN_HTTP_TIMEOUT=3s \
WS_CONNECT_RAMP=10s \
WS_RETRY_DELAY=250ms \
WS_DIAL_TIMEOUT=5s \
ROOM_STRIPES=8 \
make loadtest-step
```

Useful knobs:
- traffic: `*_CLIENTS`, `*_RPS`, `*_DURATION`, `*_ROOMS`
- SLO gate: `MAX_P95_MS`, `MAX_UPDATE_ERROR_RATE`, `MAX_WS_ERROR_RATE`
- loadgen pressure: `UPDATE_WORKERS`, `UPDATE_QUEUE_SIZE`, `LOADGEN_HTTP_TIMEOUT`
- websocket pressure shaping: `WS_CONNECT_RAMP`, `WS_RETRY_DELAY`, `WS_DIAL_TIMEOUT`
- hot-room sharding: `ROOM_STRIPES`
- target endpoints: `BASE_URLS`, `WS_URLS`
- Prometheus source: `PROM_URL` (default `http://127.0.0.1:9090`)
- disable snapshots: `ENABLE_PROM_SNAPSHOT=0`

## 6) What To Watch In Grafana During Test

Must-watch panels:
1. `Active WS Connections`: ensure connections stay stable.
2. `Score Updates / sec`: compare with requested RPS.
3. `Average Latency (ms)`: watch rising trend under stress.
4. `PubSub + Forwarding Throughput`: indicates cross-node fanout pressure.
5. `Errors / Drops`: should stay near zero in stable profile.
6. `Redis Command Latency (avg ms)`: detect Redis saturation.

Red flags:
- `websocket_write_errors_total` rises continuously
- `events_dropped_total` jumps during spike
- `score_update_latency_avg_ms` trending up and not recovering
- `ws_reconnects` from loadgen grows unusually fast
- alert firing in Prometheus (`/alerts`) for `ChatrixDroppedEvents`, `ChatrixWSWriteErrors`, or latency alerts

## 7) Capacity Decision Rule

Treat a profile as stable only when all hold:
1. `p95` update->ws latency <= your SLO (example 300-500ms).
2. update error rate <= 1% (or stricter).
3. websocket error rate <= 1%.
4. no sustained increase in dropped events / ws write errors.

Use `report.md` to pick the best stable case and set:
- production target at ~70% of that profile
- alert thresholds near SLO boundaries

## 8) Optional: Find Max Stable Envelope Automatically

Run sweep:

```bash
make bench-sweep
```

This increases clients/RPS until SLO fails, outputting CSV + summary in `.tmp/bench`.

## 9) Optional: A/B Compare Redis Topology (Shared vs Split)

Run:

```bash
make bench-ab-redis
```

This runs the same phased benchmark twice:
1. `shared`: data Redis and event Redis point to the same instance.
2. `split`: data Redis and event Redis use separate instances.

Outputs:
- `.tmp/bench/ab_redis_<timestamp>/ab_compare_report.md`
- `.tmp/bench/ab_redis_<timestamp>/shared/*`
- `.tmp/bench/ab_redis_<timestamp>/split/*`

## 10) Shutdown After Test

```bash
make stop-cluster
make monitor-down
make docker-down
```
