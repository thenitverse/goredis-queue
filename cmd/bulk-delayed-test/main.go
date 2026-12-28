package main

import (
	"context"
	"fmt"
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
	for i := 1; i <= 50; i++ {
		id := fmt.Sprintf("bulk-test-%03d", i)

		err := q.EnqueueDelayed(
			ctx, id,
			"default",
			fmt.Sprintf(`{"n":%d}`, i),

			15*time.Second,
		)
		if err != nil {
			log.Fatalf("Failed to schedule %s; %v", id, err)
		}
	}
	fmt.Println("Successfully scheduled 50 delayed jobs....")
}
