package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/thenitverse/goredis-queue/internal/queue"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	n := 500
	if v, err := strconv.Atoi(os.Getenv("CONCURRENCY")); err == nil && v > 0 {
		n = v
	}

	workMS := 2000
	if v, err := strconv.Atoi(os.Getenv("WORK_MS")); err == nil && v >= 0 {
		workMS = v
	}
	workDuration := time.Duration(workMS) * time.Millisecond

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	// Each goroutine issues its Redis calls sequentially, so it holds at most
	// one connection at a time (including while blocked in BLMove). Size the
	// pool to n plus a little headroom so no goroutine waits on the pool.
	q, err := queue.NewQueueClientWithPool(ctx, redisAddr, n+10)
	if err != nil {
		log.Fatalf("worker failed to connect to redis: %v", err)
	}
	defer q.Close()

	quiet := os.Getenv("QUIET") == "1"

	log.Printf("worker starting: concurrency=%d work_ms=%d quiet=%v", n, workMS, quiet)

	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			runWorker(ctx, q, workDuration, quiet)
		}()
	}
	wg.Wait() // ensures the main function waits for go routines to finish when you stop the worker.
}

func runWorker(ctx context.Context, q *queue.QueueClient, workDuration time.Duration, quiet bool) {
	for ctx.Err() == nil {
		jobID, ok, err := q.Dequeue(ctx, 10*time.Second)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("dequeue error: %v", err)
			time.Sleep(time.Second)
			continue
		}
		if !ok {
			continue
		}

		bg := context.Background()
		job, err := q.Claim(bg, jobID)
		if err != nil {
			log.Printf("claim %s: %v", jobID, err)
			if errors.Is(err, queue.ErrJobNotFound) {
				_ = q.Ack(bg, jobID)
			}
			continue
		}

		if err := process(job, workDuration); err != nil {
			dead, ferr := q.Fail(bg, jobID, err.Error())
			if ferr != nil {
				log.Printf("fail %s: %v", jobID, ferr)
			}
			if !quiet {
				fmt.Printf("FAILED %s (dead=%v): %v\n", jobID, dead, err)
			}
			continue
		}

		if err := q.Complete(bg, jobID); err != nil {
			log.Printf("complete %s: %v", jobID, err)
		}
		if !quiet {
			fmt.Printf("done %s\n", jobID)
		}
	}
}

func process(job *queue.Job, workDuration time.Duration) error {
	if strings.Contains(job.Payload, `"fail":true`) {
		return errors.New("simulated failure")
	}

	if workDuration > 0 {
		time.Sleep(workDuration)
	}

	return nil
}
