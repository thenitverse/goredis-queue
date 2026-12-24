#!/usr/bin/env bash
set -euo pipefail

MODE="${MODE:-http}"
JOBS="${JOBS:-100000}"
RUNS="${RUNS:-3}"
PRODUCERS="${PRODUCERS:-50}"
CSV="${CSV:-benchmark_results_100k.csv}"
FRESH_CSV="${FRESH_CSV:-1}"
API_URL="${API_URL:-http://localhost:8080}"
REDIS_ADDR="${REDIS_ADDR:-localhost:6379}"
CONCURRENCIES=(10 50 100 500)

INCLUDE_REAL_WORK="${INCLUDE_REAL_WORK:-1}"
REAL_WORK_CONCURRENCY="${REAL_WORK_CONCURRENCY:-500}"
REAL_WORK_MS="${REAL_WORK_MS:-100}"
REAL_WORK_JOBS="${REAL_WORK_JOBS:-$JOBS}"

TMP_BIN_DIR="$(mktemp -d)"
WORKER_PID=""
API_PID=""

cleanup() {
  if [[ -n "$WORKER_PID" ]] && kill -0 "$WORKER_PID" 2>/dev/null; then
    kill -TERM "$WORKER_PID" 2>/dev/null || true
    wait "$WORKER_PID" 2>/dev/null || true
  fi
  if [[ -n "$API_PID" ]] && kill -0 "$API_PID" 2>/dev/null; then
    kill -TERM "$API_PID" 2>/dev/null || true
    wait "$API_PID" 2>/dev/null || true
  fi
  rm -rf "$TMP_BIN_DIR"
}
trap cleanup EXIT INT TERM

echo "Building worker and bench binaries..."
go build -o "$TMP_BIN_DIR/worker" ./cmd/worker
go build -o "$TMP_BIN_DIR/bench" ./cmd/bench

if [[ "$MODE" == "http" ]]; then
  if ! curl -sf "$API_URL/stats" >/dev/null 2>&1; then
    echo "API not reachable at $API_URL; building and starting cmd/api..."
    go build -o "$TMP_BIN_DIR/api" ./cmd/api
    "$TMP_BIN_DIR/api" >/dev/null 2>&1 &
    API_PID=$!

    for _ in $(seq 1 50); do
      if curl -sf "$API_URL/stats" >/dev/null 2>&1; then
        break
      fi
      sleep 0.1
    done

    if ! curl -sf "$API_URL/stats" >/dev/null 2>&1; then
      echo "ERROR: API failed to start at $API_URL" >&2
      exit 1
    fi
  fi
fi

if [[ "$FRESH_CSV" == "1" ]]; then
  rm -f "$CSV"
fi

run_config() {
  local c="$1"
  local work_ms="$2"
  local jobs="$3"

  for run in $(seq 1 "$RUNS"); do
    echo ""
    echo "=== Sweep run $run/$RUNS: mode=$MODE concurrency=$c work_ms=$work_ms jobs=$jobs producers=$PRODUCERS ==="

    docker exec redis-broker redis-cli FLUSHDB >/dev/null

    CONCURRENCY="$c" WORK_MS="$work_ms" QUIET=1 "$TMP_BIN_DIR/worker" &
    WORKER_PID=$!
    sleep 1

    if ! kill -0 "$WORKER_PID" 2>/dev/null; then
      echo "ERROR: worker exited unexpectedly for concurrency=$c" >&2
      exit 1
    fi

    "$TMP_BIN_DIR/bench" \
      -mode "$MODE" \
      -api "$API_URL" \
      -redis "$REDIS_ADDR" \
      -jobs "$jobs" \
      -producers "$PRODUCERS" \
      -concurrency "$c" \
      -work-ms "$work_ms" \
      -csv "$CSV"

    kill -TERM "$WORKER_PID"
    wait "$WORKER_PID" || true
    WORKER_PID=""
  done
}

for c in "${CONCURRENCIES[@]}"; do
  run_config "$c" 0 "$JOBS"
done

if [[ "$INCLUDE_REAL_WORK" == "1" ]]; then
  run_config "$REAL_WORK_CONCURRENCY" "$REAL_WORK_MS" "$REAL_WORK_JOBS"
fi

echo ""
echo "=== Raw Per-Run Benchmark Results ($CSV) ==="
column -t -s, "$CSV"

echo ""
echo "=== Median Summary Table (README-ready Markdown) ==="
"$TMP_BIN_DIR/bench" -summarize "$CSV"
