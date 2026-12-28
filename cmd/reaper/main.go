package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/thenitverse/goredis-queue/internal/queue"
)

func durationEnv(key string, fallback time.Duration) time.Duration {
	if raw := os.Getenv(key); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

func main() {
	staleAfter := flag.Duration("stale", durationEnv("REAPER_STALE_AFTER", 45*time.Second), "duration before a PROCESSING job is considered stale")
	pollInterval := flag.Duration("interval", durationEnv("REAPER_POLL_INTERVAL", 1*time.Second), "reaper polling interval")
	flag.Parse()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	q, err := queue.NewQueueClient(ctx, redisAddr)
	if err != nil {
		log.Fatalf("reaper failed to connect to Redis: %v", err)
	}
	defer q.Close()

	log.Printf("Reaper started (stale=%s interval=%s)", *staleAfter, *pollInterval)

	ticker := time.NewTicker(*pollInterval)
	defer ticker.Stop()

	// Check immediately on startup, then periodically.
	recoverJobs := func() {
		n, err := q.RecoverStale(ctx, *staleAfter)
		if err != nil {
			log.Printf("recovery error: %v", err)
			return
		}
		if n > 0 {
			log.Printf("recovered %d stale job(s)", n)
		}
	}

	recoverJobs()

	for {
		select {
		case <-ctx.Done():
			log.Println("Reaper shutting down")
			return
		case <-ticker.C:
			recoverJobs()
		}
	}
}
