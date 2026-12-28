# goredis-queue

A background job queue written in Go and Redis. It supports immediate and delayed jobs, retries with exponential backoff, a dead-letter queue, and crash recovery when a worker gets killed mid-job.

I built this to learn how job queues actually hold up under crashes and load, without pulling in a framework. The only external dependency is `go-redis/v9` (Go 1.26).

![Before vs After 100k Job Benchmark](./benchmark_comparison.svg)

## How it works

There are four services that only talk to Redis, not directly to each other (plus benchmark and CLI test tools under `cmd/`):

```text
HTTP client -> cmd/api (:8080)
                    |
                    v
                 [Redis]
         job:<id>         (Hash: payload, status, retries, timestamps, reaper_seen)
         queue:pending    (List: waiting job IDs)
         queue:processing (List: jobs currently held by a worker)
         queue:delayed    (Sorted set: job ID scored by run-at unix ms)
         queue:dead       (List: jobs that failed 3 times)
          ^          ^          ^
          |          |          |
     cmd/worker  cmd/scheduler  cmd/reaper
```

Instead of putting full JSON payloads inside queue lists, the payload lives in a `job:<id>` hash and the lists only carry job IDs. That keeps queue operations small and lets the API inspect a job in one lookup.

I used Redis Lists with Lua scripts instead of Redis Streams to keep the FIFO model simple, stay in full control of delayed/retry scheduling and the `reaper_seen` flag, and avoid managing stream trimming (`XDEL`/`XTRIM`).

### Job lifecycle

1. **Enqueue:** `enqueueScript` (Lua) creates the `job:<id>` hash and pushes the ID into `queue:pending` in one atomic step.
2. **Dequeue:** Workers block on `BLMOVE` to move one ID from `queue:pending` to `queue:processing`. If a worker crashes right here, the ID is still sitting in `queue:processing`, so it is not lost.
3. **Claim:** `claimScript` (Lua) reads the hash, sets `status=PROCESSING`, updates `claimed_at`/`updated_at`, and resets `reaper_seen=0`. If the hash is missing, it returns `nil` instead of creating a blank hash.
4. **Finish or retry:**
   - On success, `completeScript` (Lua) removes the ID from `queue:processing` and sets `status=COMPLETED` atomically.
   - On failure, `Fail` increments `retries` and moves the job to `queue:delayed` using exponential backoff (`2s`, then `4s`, formula `2^(attempt-1) * 2s`, capped at `60s`). After `3` attempts, it moves to `queue:dead`.
5. **Delayed jobs and retries:** `cmd/scheduler` moves due jobs from `queue:delayed` back to `queue:pending` using `moveDueScript` (Lua). Because retries also live in `queue:delayed`, the scheduler needs to be running for retries to fire.
6. **Crash recovery:** `cmd/reaper` checks `queue:processing` and runs `recoverScript` (Lua) for each ID:
   - If `status=PROCESSING` and `updated_at` is older than the stale threshold (default `45s`), it re-queues the job (or sends it to `queue:dead` on retry 3).
   - If a worker died right between `BLMOVE` and `Claim` (so status is still `QUEUED`), the reaper sets `reaper_seen=1` on the first scan and waits one tick before recovering it. That keeps slow-but-healthy claims from being falsely re-queued.
   - If the `job:<id>` hash no longer exists at all, it just removes the leftover ID.

All state changes on the hot path run as Lua scripts so Redis executes each one atomically without other clients cutting in between steps.

On shutdown (`Ctrl+C` or `SIGTERM`), `cmd/worker` cancels the context passed to `BLMOVE` so idle goroutines stop taking new jobs, while `Claim`, `Complete`, and `Fail` use `context.Background()` and wait on a `sync.WaitGroup`. That way in-flight jobs finish writing their final state to Redis instead of getting cut off.

## Folder layout

- `cmd/api` - HTTP server on `:8080`
- `cmd/worker` - concurrent worker pool
- `cmd/scheduler` - moves due delayed and retry jobs (batches of 100, polling every 500ms when idle)
- `cmd/reaper` - stale job recovery loop
- `cmd/bench` - 100k load generator, latency percentiles, Redis stats, CSV summarizer
- `cmd/producer`, `cmd/delayed-producer`, `cmd/bulk-delayed-test` - small CLI scripts for pushing test jobs
- `internal/queue` - Redis client, Lua scripts, retry/recovery logic, integration tests
- `scripts/` - benchmark sweep runner (`run_bench.sh`) and SVG chart script (`plot_bench.py`)

## Running it locally

Start Redis (AOF persistence is enabled with a named `redis-data` volume so queued jobs survive container restarts):

```bash
docker compose up -d
```

Run the four services in separate terminals:

```bash
go run ./cmd/api
CONCURRENCY=20 WORK_MS=500 go run ./cmd/worker
go run ./cmd/scheduler
go run ./cmd/reaper
```

Config (all optional, `REDIS_ADDR` defaults to `localhost:6379`):

- `cmd/worker`: `CONCURRENCY` (default `500`), `WORK_MS` (default `2000`, set `0` to skip sleeping), `QUIET=1` (hides per-job stdout)
- `cmd/reaper`: `-stale` / `REAPER_STALE_AFTER` (default `45s`), `-interval` / `REAPER_POLL_INTERVAL` (default `1s`)

### HTTP endpoints

Enqueue a job (`delay_seconds` is optional, max body size is 1 MiB, returns `202 Accepted`):

```bash
curl -X POST http://localhost:8080/jobs \
  -H "Content-Type: application/json" \
  -d '{"type":"email","payload":{"to":"user@example.com"},"delay_seconds":0}'
```

Tip: add `"fail":true` inside `payload` to force a simulated failure and watch retries and `queue:dead`.

Check one job or queue counts:

```bash
curl http://localhost:8080/jobs/<id>
curl http://localhost:8080/stats
```

## Cutting Redis commands (14 to 10 per job)

Before optimizing, I checked `INFO commandstats` on a 10,000-job run (`MODE=redis`, `CONCURRENCY=50`). Every job was taking 14 Redis commands.

Moving `Enqueue`, `Claim`, and `Complete` to Lua and storing `reaper_seen` directly on the job hash (instead of a separate Redis Set) cut out `MULTI`/`EXEC`, `EXISTS`, and `SREM`:

| Command | Before (14/job) | After (10/job) |
| :--- | ---: | ---: |
| `MULTI` + `EXEC` | 40,000 | 0 |
| `EXISTS` | 10,000 | 0 |
| `SREM` | 10,000 | 0 |
| `EVALSHA` | 10,000 | 30,000 |
| `HSET` | 30,000 | 30,000 |
| `LPUSH` + `HGETALL` + `LREM` | 30,000 | 30,000 |
| `BLMOVE` (+50 idle workers) | 10,050 | 10,050 |
| **Queue total** | **140,000** | **100,000 (-28.6%)** |

I tried a 9-command version using a `Pipeline()` for `Enqueue` first, then decided to pay 1 extra command for `enqueueScript` so a dropped connection cannot leave a hash saved without its ID in `queue:pending`.

## Crash test (`kill -9`)

Both tests used `cmd/reaper -stale 2s -interval 250ms` against live worker processes:

- **Clean run** (200 jobs, `WORK_MS=200`, `CONCURRENCY=20`): finished in `2.059s` with `completed=200`, `failed=0`, `dead=0`, `retried_jobs=0` (no false recoveries).
- **`kill -9` mid-drain** (200 jobs, 2 workers x `CONCURRENCY=10`, `WORK_MS=500`): killed `worker1` at `t=1.0s` while 20 jobs were in `processing` and 140 were in `pending`. The surviving worker and reaper finished in `9.083s`. Final Redis state: `completed=200`, `failed=0`, `dead=0`, `retried_jobs=10`, all queues empty. Reaper logged `recovered 10 stale job(s)`.

## Benchmarks (100k jobs, median of 3 runs)

All runs happened on one machine with Go on the host and `redis:alpine` in Docker (before enabling AOF in `docker-compose.yml`), using 50 concurrent producers (30 runs / 3M jobs after optimization, 0 failed enqueues). Raw numbers are in `benchmark_results_100k.csv` and `benchmark_results_100k_after.csv`.

### After optimization (10 cmds/job)

| Mode | Work (ms) | Workers | Throughput (jobs/s) | Dispatch p99 (ms) | Avg Redis ops/s | Cmds/job |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| http | 0 | 10 | 9,264 | 7,616 | 92,852 | 10.02 |
| http | 0 | 50 | 12,559 | 3,530 | 125,729 | 10.01 |
| http | 0 | 100 | 12,281 | 1,868 | 122,889 | 10.01 |
| http | 0 | 500 | 11,569 | 8 | 115,692 | 10.00 |
| http | 100 | 500 | 4,824 | 16,740 | 48,486 | 10.05 |
| redis | 0 | 10 | 9,627 | 8,001 | 96,517 | 10.03 |
| redis | 0 | 50 | 13,117 | 3,833 | 131,347 | 10.01 |
| redis | 0 | 100 | 13,567 | 1,962 | 135,768 | 10.01 |
| redis | 0 | 500 | 10,084 | 9 | 100,855 | 10.00 |
| redis | 100 | 500 | 4,814 | 17,526 | 48,411 | 10.06 |

**Why Dispatch p99 looks high at low worker counts (and on 100ms jobs):** `Dispatch p99` measures `claimed_at - created_at`, and the 50 producers push all 100k jobs in a few seconds, much faster than 10 workers (~9.5k jobs/s) or 500 workers on 100ms jobs (~4.8k jobs/s) can drain them. So values like `7.6s` and `16.7s` are mostly time spent waiting in the backlog for a free worker, not queue overhead. At 500 workers on `0ms` jobs, workers keep up with incoming producers, so the backlog disappears and `Dispatch p99` drops to `8ms` (http) and `9ms` (redis).

*(Timestamps are read back from Redis after the drain finishes so those extra `HMGET` calls do not affect drain time or `Cmds/job`. The small fractions above `10.00` come from `10ms` stats polling, `INFO stats`, and idle `BLMOVE`s during each run.)*

### What actually surprised me

I expected cutting 28.6% of Redis commands to give a much bigger speedup. Instead, average Redis ops/sec dropped by roughly 25 to 30%, while peak throughput only moved from **13,089 to 13,567 jobs/s (+3.7%)** (HTTP mode improved at C=50, 100, and 500 by +2.0%, +5.7%, and +1.8%). On realistic 100ms jobs (theoretical ceiling 5,000 jobs/s with 500 workers), throughput stayed right around **4,814 to 4,824 jobs/s (~96.5% efficiency)** while Redis load dropped from ~67.8k to ~48.4k ops/s.

The likely reason is that cutting commands inside Redis did not change the **4 sequential network round-trips** per job (`Enqueue`, `BLMOVE`, `Claim`, `Complete`). On 0ms jobs, waiting on socket reads, parses, and replies on Redis's single thread (along with Lua overhead and `LREM` contention at 500 workers) is most likely the main limit here, not the extra commands inside a script. I have not profiled Redis CPU % or tested `--io-threads` yet, so that is an inference from the benchmark numbers rather than a direct CPU measurement.

## Tests and reproducing the benchmarks

```bash
# Integration tests (needs Redis on localhost:6379; flushes the DB)
go test -v ./internal/queue

# Re-run the 100k sweeps
CSV=benchmark_results_100k_after.csv ./scripts/run_bench.sh
MODE=redis FRESH_CSV=0 CSV=benchmark_results_100k_after.csv ./scripts/run_bench.sh

# Rebuild the comparison chart
python3 scripts/plot_bench.py \
  --before benchmark_results_100k.csv \
  --after benchmark_results_100k_after.csv
```

## Known limitations and next ideas

- **At-least-once delivery:** If a worker finishes an external side effect and crashes before `Complete` runs, the reaper will re-queue the job, so real handlers need to be idempotent.
- **No worker heartbeat:** There is no lease renewal while a job is running. Any job that takes longer than the stale threshold (default `45s`) will be treated as crashed and re-queued mid-execution, so set `-stale` (or `REAPER_STALE_AFTER`) higher than your longest job.
- **No auth or rate limiting:** `cmd/api` has no authentication or rate limiting and is meant for local or internal use, not direct public exposure.
- **List scanning in `queue:processing`:** `LREM` and `LRANGE 0 -1` are `O(N)`. Switching `processing` to a sorted set keyed by deadline would make removals `O(log N)` and let the reaper fetch only expired jobs.
- **Fewer round-trips:** Batching claims/acks or merging `Dequeue` and `Claim` would help get past the 4-RTT ceiling.
- **`Fail` is still a read + `TxPipeline`:** Moving it to Lua would avoid the extra `GetJob` read on failures.
- **Worker autoscaling:** Right now worker concurrency is fixed at startup. Scaling between min and max workers based on `queue:pending` depth is next on the list.
