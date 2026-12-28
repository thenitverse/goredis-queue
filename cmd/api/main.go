package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/thenitverse/goredis-queue/internal/queue"
)

type server struct {
	q *queue.QueueClient
}
type createReq struct {
	Type         string          `json:"type"`
	Payload      json.RawMessage `json:"payload"`
	DelaySeconds int             `json:"delay_seconds"`
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "job-" + hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *server) createJob(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	var req createReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "body must be JSON with a payload"})
		return
	}
	if req.DelaySeconds < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "delay_seconds must be >= 0"})
		return
	}

	id := newID()
	var err error
	if req.DelaySeconds > 0 {
		err = s.q.EnqueueDelayed(
			r.Context(),
			id,
			req.Type,
			string(req.Payload),
			time.Duration(req.DelaySeconds)*time.Second,
		)
	} else {
		err = s.q.Enqueue(r.Context(), id, req.Type, string(req.Payload))
	}
	if err != nil {
		log.Printf("enqueue: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not enqueue"})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]string{"id": id})
}
func (s *server) getJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.q.GetJob(r.Context(), r.PathValue("id"))
	if errors.Is(err, queue.ErrJobNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "job not found"})
		return
	}
	if err != nil {
		log.Printf("get job: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Internal error"})
		return
	}
	writeJSON(w, http.StatusOK, job)
}
func (s *server) stats(w http.ResponseWriter, r *http.Request) {
	st, err := s.q.Stats(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "Internal error"})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	q, err := queue.NewQueueClient(ctx, redisAddr)
	if err != nil {
		log.Fatalf("api failed to connect to redis: %v", err)

	}
	defer q.Close()

	s := &server{q: q}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", s.createJob)
	mux.HandleFunc("GET /jobs/{id}", s.getJob)
	mux.HandleFunc("GET /stats", s.stats)

	srv := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)

	}()

	log.Println("API listening on :8080")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}

}
