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

I used Redis Lists with Lua scripts instead of Redis Streams to keep the FIFO model simple, stay in full control of delayed/retry scheduling and the `reaper_seen` flag, and avoid managing stream trimming (`XDEL`/`XTRIM`). (I experimented with Streams briefly earlier and removed the unused file after sticking with Lists.)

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

Start Redis:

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

I tried a 9-command version using a `Pipeline()` for `Enqueue` first, then decided to pay 1 extra command for

