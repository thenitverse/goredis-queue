package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/thenitverse/goredis-queue/internal/queue"
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt, syscall.SIGTERM,
	)
	defer stop()

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	q, err := queue.NewQueueClient(ctx, redisAddr)
	if err != nil {
		log.Fatalf("scheduler failed to connect to redis: %v", err)

	}
	defer q.Close()
	log.Println("Scheduler started...")

	const batchSize = 100
	moveDue := func() {
		total := 0
		for ctx.Err() == nil {
			n, err := q.MoveDue(ctx, batchSize)
			if err != nil {
				log.Printf("move due error: %v", err)
				break
			}
			total += n
			if n < batchSize {
				break
			}
		}
		if total > 0 {
			log.Printf("moved %d due job(s)", total)
		}
	}
	moveDue()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("Scheduler shutting down")
			return
		case <-ticker.C:
			moveDue()
		}
	}
}
