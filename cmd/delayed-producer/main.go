package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/thenitverse/goredis-queue/internal/queue"
)

func main() {
	ctx := context.Background()

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	q, err := queue.NewQueueClient(ctx, redisAddr)
	if err != nil {
		log.Fatal(err)
	}
	defer q.Close()

	err = q.EnqueueDelayed(
		ctx,
		"phase4-test-001",
		"default",
		`{"n":101}`,
		10*time.Second,
	)
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Scheduled delayed-test-1 for 10 seconds from now")
}
