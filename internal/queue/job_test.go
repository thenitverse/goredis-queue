package queue

import (
	"context"
	"errors"
	"testing"
	"time"
)

func newTestQueue(t *testing.T) *QueueClient {
	t.Helper()
	ctx := context.Background()
	q, err := NewQueueClient(ctx, "localhost:6379")
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	t.Cleanup(func() {
		_ = q.redisClient.FlushDB(context.Background()).Err()
		_ = q.Close()
	})
	if err := q.redisClient.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flushdb: %v", err)
	}
	return q
}

func TestEnqueueClaimCompleteLifecycle(t *testing.T) {
	ctx := context.Background()
	q := newTestQueue(t)

	if err := q.Enqueue(ctx, "job-1", "email", `{"to":"a@b.com"}`); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	id, ok, err := q.Dequeue(ctx, time.Second)
	if err != nil || !ok || id != "job-1" {
		t.Fatalf("Dequeue = (%q, %v, %v), want (job-1, true, nil)", id, ok, err)
	}

	job, err := q.Claim(ctx, id)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if job.ID != "job-1" || job.JobType != "email" || job.Payload != `{"to":"a@b.com"}` {
		t.Fatalf("unexpected job fields: %+v", job)
	}
	if job.Status != StatusProcessing {
		t.Fatalf("claimed status = %q, want %q", job.Status, StatusProcessing)
	}
	if job.ClaimedAt == 0 || job.UpdatedAt < job.CreatedAt || job.ClaimedAt != job.UpdatedAt {
		t.Fatalf("unexpected timestamps: created=%d claimed=%d updated=%d", job.CreatedAt, job.ClaimedAt, job.UpdatedAt)
	}

	if err := q.Complete(ctx, id); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	got, err := q.GetJob(ctx, id)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.Status != StatusCompleted {
		t.Fatalf("final status = %q, want %q", got.Status, StatusCompleted)
	}
	st, err := q.Stats(ctx)
	if err != nil {
		t.Fatalf("Stats: %v", err)
	}
	if st["pending"] != 0 || st["processing"] != 0 {
		t.Fatalf("expected drained queues, got %+v", st)
	}
}

func TestClaimMissingDoesNotCreatePhantomHash(t *testing.T) {
	ctx := context.Background()
	q := newTestQueue(t)

	_, err := q.Claim(ctx, "does-not-exist")
	if !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("Claim missing err = %v, want ErrJobNotFound", err)
	}

	exists, err := q.redisClient.Exists(ctx, jobKey("does-not-exist")).Result()
	if err != nil {
		t.Fatalf("Exists: %v", err)
	}
	if exists != 0 {
		t.Fatalf("phantom hash created for missing job")
	}
}

func TestRecoverStalePreClaimCrashAndSeenReset(t *testing.T) {
	ctx := context.Background()
	q := newTestQueue(t)

	// Case 1: Worker dequeues (BLMOVE) and crashes before Claim.
	if err := q.Enqueue(ctx, "pre-claim-1", "work", `{}`); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if _, ok, err := q.Dequeue(ctx, time.Second); err != nil || !ok {
		t.Fatalf("Dequeue: ok=%v err=%v", ok, err)
	}

	// First reaper tick marks reaper_seen=1 and waits a tick.
	n, err := q.RecoverStale(ctx, 30*time.Second)
	if err != nil || n != 0 {
		t.Fatalf("tick 1 RecoverStale = (%d, %v), want (0, nil)", n, err)
	}
	seen, err := q.redisClient.HGet(ctx, jobKey("pre-claim-1"), "reaper_seen").Result()
	if err != nil || seen != "1" {
		t.Fatalf("reaper_seen after tick 1 = (%q, %v), want (1, nil)", seen, err)
	}

	// Second reaper tick recovers the crashed pre-claim job back to pending.
	n, err = q.RecoverStale(ctx, 30*time.Second)
	if err != nil || n != 1 {
		t.Fatalf("tick 2 RecoverStale = (%d, %v), want (1, nil)", n, err)
	}
	got, err := q.GetJob(ctx, "pre-claim-1")
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.Status != StatusQueued || got.Retries != 1 {
		t.Fatalf("after recovery: status=%q retries=%d, want QUEUED/1", got.Status, got.Retries)
	}
	seen, _ = q.redisClient.HGet(ctx, jobKey("pre-claim-1"), "reaper_seen").Result()
	if seen != "0" {
		t.Fatalf("reaper_seen after recovery = %q, want 0", seen)
	}

	// Case 2: Worker dequeues, tick 1 marks seen=1, then worker Claims (resets seen=0 -> PROCESSING).
	id, ok, err := q.Dequeue(ctx, time.Second)
	if err != nil || !ok || id != "pre-claim-1" {
		t.Fatalf("re-Dequeue = (%q, %v, %v)", id, ok, err)
	}
	if n, err := q.RecoverStale(ctx, 30*time.Second); err != nil || n != 0 {
		t.Fatalf("grace tick = (%d, %v), want (0, nil)", n, err)
	}
	if _, err := q.Claim(ctx, id); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	seen, _ = q.redisClient.HGet(ctx, jobKey(id), "reaper_seen").Result()
	if seen != "0" {
		t.Fatalf("reaper_seen after Claim = %q, want 0", seen)
	}
	// Active PROCESSING job within maxAge must NOT be recovered.
	if n, err := q.RecoverStale(ctx, 30*time.Second); err != nil || n != 0 {
		t.Fatalf("active job RecoverStale = (%d, %v), want (0, nil)", n, err)
	}
}

func TestRecoverStalePostClaimAndDeadLetterAndOrphan(t *testing.T) {
	ctx := context.Background()
	q := newTestQueue(t)

	if err := q.Enqueue(ctx, "stale-1", "work", `{}`); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if _, ok, err := q.Dequeue(ctx, time.Second); err != nil || !ok {
		t.Fatalf("Dequeue: ok=%v err=%v", ok, err)
	}
	if _, err := q.Claim(ctx, "stale-1"); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	// Simulate worker dying mid-processing by backdating updated_at.
	oldTS := time.Now().Add(-2 * time.Minute).UnixMilli()
	if err := q.redisClient.HSet(ctx, jobKey("stale-1"), "updated_at", oldTS).Err(); err != nil {
		t.Fatalf("backdate updated_at: %v", err)
	}

	// Recover through retries 1, 2 -> QUEUED, then retry 3 -> DEAD.
	for attempt := 1; attempt <= MaxRetries; attempt++ {
		if attempt > 1 {
			if _, ok, err := q.Dequeue(ctx, time.Second); err != nil || !ok {
				t.Fatalf("attempt %d Dequeue: ok=%v err=%v", attempt, ok, err)
			}
			if _, err := q.Claim(ctx, "stale-1"); err != nil {
				t.Fatalf("attempt %d Claim: %v", attempt, err)
			}
			if err := q.redisClient.HSet(ctx, jobKey("stale-1"), "updated_at", oldTS).Err(); err != nil {
				t.Fatalf("attempt %d backdate: %v", attempt, err)
			}
		}
		n, err := q.RecoverStale(ctx, 30*time.Second)
		if err != nil || n != 1 {
			t.Fatalf("attempt %d RecoverStale = (%d, %v), want (1, nil)", attempt, n, err)
		}
	}

	got, err := q.GetJob(ctx, "stale-1")
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.Status != StatusDead || got.Retries != MaxRetries || got.Error != "worker crashed" {
		t.Fatalf("expected DEAD after MaxRetries, got %+v", got)
	}
	deadLen, err := q.redisClient.LLen(ctx, deadKey).Result()
	if err != nil || deadLen != 1 {
		t.Fatalf("dead list len = (%d, %v), want (1, nil)", deadLen, err)
	}

	// Orphan ID in processing with no job hash should be dropped cleanly.
	if err := q.redisClient.LPush(ctx, processingKey, "orphan-id").Err(); err != nil {
		t.Fatalf("LPush orphan: %v", err)
	}
	if n, err := q.RecoverStale(ctx, 30*time.Second); err != nil || n != 0 {
		t.Fatalf("orphan RecoverStale = (%d, %v), want (0, nil)", n, err)
	}
	procLen, err := q.redisClient.LLen(ctx, processingKey).Result()
	if err != nil || procLen != 0 {
		t.Fatalf("processing len after orphan drop = (%d, %v), want (0, nil)", procLen, err)
	}
}
