package queue

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	StatusQueued     = "QUEUED"
	StatusProcessing = "PROCESSING"
	StatusCompleted  = "COMPLETED"
	StatusFailed     = "FAILED"
	deadKey          = "queue:dead"
	StatusDead       = "DEAD"
	MaxRetries       = 3
	seenKey          = "queue:processing:seen"
)
const delayedKey = "queue:delayed"
const StatusScheduled = "SCHEDULED"

var ErrJobNotFound = errors.New("job not found")
var claimScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 0 then return nil end
redis.call('SREM', KEYS[2], ARGV[2])
redis.call('HSET', KEYS[1], 'status', 'PROCESSING', 'updated_at', ARGV[1])
return redis.call('HGETALL', KEYS[1])
`)

type Job struct {
	ID        string `redis:"id"       json:"id"`
	JobType   string `redis:"type"    json:"type"`
	Status    string `redis:"status"    json:"status"`
	Payload   string `redis:"payload"   json:"payload"`
	Retries   int    `redis:"retries"   json:"retries"`
	Error     string `redis:"error"     json:"error"`
	CreatedAt int64  `redis:"created_at" json:"created_at"`
	UpdatedAt int64  `redis:"updated_at" json:"updated_at"`
}

func jobKey(id string) string {
	jobId := "job:" + id
	return jobId
}

func now() int64 {
	return time.Now().UnixMilli()
}

func (q *QueueClient) Claim(ctx context.Context, id string) (*Job, error) {
	kv, err := claimScript.Run(ctx, q.redisClient,
		[]string{jobKey(id), seenKey}, now(), id).StringSlice()
	if errors.Is(err, redis.Nil) {
		return nil, ErrJobNotFound
	}
	if err != nil {
		return nil, err
	}
	return jobFromPairs(kv), nil

}
func jobFromPairs(kv []string) *Job {
	j := &Job{}
	for i := 0; i+1 < len(kv); i += 2 {
		v := kv[i+1]
		switch kv[i] {
		case "id":
			j.ID = v
		case "type":
			j.JobType = v
		case "status":
			j.Status = v
		case "payload":
			j.Payload = v
		case "error":
			j.Error = v
		case "retries":
			j.Retries, _ = strconv.Atoi(v)
		case "created_at":
			j.CreatedAt, _ = strconv.ParseInt(v, 10, 64)
		case "updated_at":
			j.UpdatedAt, _ = strconv.ParseInt(v, 10, 64)
		}
	}
	return j
}

func (q *QueueClient) Stats(ctx context.Context) (map[string]int64, error) {
	pipe := q.redisClient.Pipeline()
	pending := pipe.LLen(ctx, pendingKey)
	processing := pipe.LLen(ctx, processingKey)
	delayed := pipe.ZCard(ctx, delayedKey)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	return map[string]int64{
		"pending":    pending.Val(),
		"processing": processing.Val(),
		"delayed":    delayed.Val(),
	}, nil
}

func (q *QueueClient) Enqueue(ctx context.Context, id, jobType, payload string) error {
	pipe := q.redisClient.TxPipeline()
	pipe.HSet(ctx, jobKey(id), map[string]any{
		"id":         id,
		"type":       jobType,
		"status":     StatusQueued,
		"payload":    payload,
		"retries":    0,
		"created_at": now(),
		"updated_at": now(),
	})
	pipe.LPush(ctx, pendingKey, id)
	_, err := pipe.Exec(ctx)
	return err
}

var recoverScript = redis.NewScript(`
-- KEYS: processing, pending, dead, job hash, seen set
-- ARGV: id, now, maxAgeMs, maxRetries
local id = ARGV[1]
if not redis.call('LPOS', KEYS[1], id) then
  redis.call('SREM', KEYS[5], id)          -- already acked
  return 0
end
local status = redis.call('HGET', KEYS[4], 'status')
if status == 'PROCESSING' then
  local upd = tonumber(redis.call('HGET', KEYS[4], 'updated_at') or '0')
  if tonumber(ARGV[2]) - upd < tonumber(ARGV[3]) then return 0 end
elseif status then
  if redis.call('SISMEMBER', KEYS[5], id) == 0 then
    redis.call('SADD', KEYS[5], id)        -- first sighting: wait a tick
    return 0
  end
end
redis.call('SREM', KEYS[5], id)
redis.call('LREM', KEYS[1], 1, id)
if not status then return 0 end           -- hash missing: drop orphan ID
local retries = redis.call('HINCRBY', KEYS[4], 'retries', 1)
if retries >= tonumber(ARGV[4]) then
  redis.call('HSET', KEYS[4], 'status', 'DEAD', 'error', 'worker crashed', 'updated_at', ARGV[2])
  redis.call('LPUSH', KEYS[3], id)
  return 2
end
redis.call('HSET', KEYS[4], 'status', 'QUEUED', 'updated_at', ARGV[2])
redis.call('LPUSH', KEYS[2], id)
return 1
`)

func (q *QueueClient) RecoverStale(ctx context.Context, maxAge time.Duration) (int, error) {
	ids, err := q.redisClient.LRange(ctx, processingKey, 0, -1).Result()
	if err != nil {
		return 0, err
	}
	recovered := 0
	for _, id := range ids {
		n, err := recoverScript.Run(ctx, q.redisClient,
			[]string{processingKey, pendingKey, deadKey, jobKey(id), seenKey},
			id, now(), maxAge.Milliseconds(), MaxRetries).Int()
		if err != nil {
			return recovered, err
		}
		if n > 0 {
			recovered++
		}
	}
	return recovered, nil
}

func (q *QueueClient) GetJob(ctx context.Context, id string) (*Job, error) {
	cmd := q.redisClient.HGetAll(ctx, jobKey(id))
	if err := cmd.Err(); err != nil {
		return nil, err
	}
	if len(cmd.Val()) == 0 {
		return nil, ErrJobNotFound
	}
	var j Job
	if err := cmd.Scan(&j); err != nil {
		return nil, err
	}
	return &j, nil

}
func (q *QueueClient) SetStatus(ctx context.Context, id, status string) error {
	return q.redisClient.HSet(ctx, jobKey(id), "status", status, "updated_at", now()).Err()
}
func (q *QueueClient) MarkFailed(ctx context.Context, id, errmsg string) error {
	pipe := q.redisClient.TxPipeline()
	pipe.HSet(ctx, jobKey(id), "status", StatusFailed, "error", errmsg, "updated_at", now())
	pipe.HIncrBy(ctx, jobKey(id), "retries", 1)
	_, err := pipe.Exec(ctx)
	return err

}

func (q *QueueClient) EnqueueDelayed(ctx context.Context, id, jobType, payload string, delay time.Duration) error {
	runAt := time.Now().Add(delay).UnixMilli()
	pipe := q.redisClient.TxPipeline()
	pipe.HSet(ctx, jobKey(id), map[string]any{
		"id":         id,
		"type":       jobType,
		"status":     StatusScheduled,
		"payload":    payload,
		"retries":    0,
		"created_at": now(),
		"updated_at": now(),
	})

	pipe.ZAdd(ctx, delayedKey, redis.Z{
		Score:  float64(runAt),
		Member: id,
	})
	_, err := pipe.Exec(ctx)
	return err
}

var moveDueScript = redis.NewScript(`
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  redis.call('LPUSH', KEYS[2], id)
  redis.call('HSET', ARGV[3] .. id, 'status', 'QUEUED', 'updated_at', ARGV[1])
end
return #ids
`)

// MoveDue moves up to limit due jobs from delayed to pending, atomically.
func (q *QueueClient) MoveDue(ctx context.Context, limit int) (int, error) {
	return moveDueScript.Run(ctx, q.redisClient,
		[]string{delayedKey, pendingKey},
		now(), limit, "job:",
	).Int()
}

func backoff(attempt int) time.Duration {
	d := time.Duration(1<<(attempt-1)) * 2 * time.Second
	if d > time.Minute {
		d = time.Minute
	}
	return d
}

func (q *QueueClient) Complete(ctx context.Context, id string) error {
	pipe := q.redisClient.TxPipeline()
	pipe.LRem(ctx, processingKey, 1, id)
	pipe.HSet(ctx, jobKey(id), "status", StatusCompleted, "updated_at", now())
	_, err := pipe.Exec(ctx)
	return err
}

func (q *QueueClient) Fail(ctx context.Context, id, errMsg string) (bool, error) {
	job, err := q.GetJob(ctx, id)
	if err != nil {
		return false, err
	}
	attempts := job.Retries + 1
	dead := attempts >= MaxRetries

	pipe := q.redisClient.TxPipeline()
	pipe.LRem(ctx, processingKey, 1, id)
	pipe.HIncrBy(ctx, jobKey(id), "retries", 1)
	if dead {
		pipe.HSet(ctx, jobKey(id), "status", StatusDead, "error", errMsg, "updated_at", now())
		pipe.LPush(ctx, deadKey, id)
	} else {
		runAt := time.Now().Add(backoff(attempts)).UnixMilli()
		pipe.HSet(ctx, jobKey(id), "status", StatusScheduled, "error", errMsg, "updated_at", now())
		pipe.ZAdd(ctx, delayedKey, redis.Z{Score: float64(runAt), Member: id})

	}
	_, err = pipe.Exec(ctx)
	return dead, err
}
