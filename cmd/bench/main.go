package main

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/thenitverse/goredis-queue/internal/queue"
)

var csvHeader = []string{
	"timestamp",
	"mode",
	"jobs",
	"producers",
	"worker_concurrency",
	"work_ms",
	"failed",
	"enqueue_sec",
	"enqueue_jobs_per_sec",
	"drain_sec",
	"throughput_jobs_per_sec",
	"p50_ms",
	"p95_ms",
	"p99_ms",
	"redis_peak_ops_per_sec",
	"redis_avg_ops_per_sec",
	"redis_cmds_per_job",
}

type benchResult struct {
	Timestamp          string
	Mode               string
	Jobs               int
	Producers          int
	WorkerConcurrency  int
	WorkMS             int
	Failed             int64
	EnqueueSec         float64
	EnqueueJobsPerSec  float64
	DrainSec           float64
	ThroughputPerSec   float64
	P50MS              string
	P95MS              string
	P99MS              string
	RedisPeakOpsPerSec string
	RedisAvgOpsPerSec  string
	RedisCmdsPerJob    string
}

func main() {
	mode := flag.String("mode", "http", "enqueue mode: http or redis")
	apiURL := flag.String("api", "http://localhost:8080", "API base URL (for -mode http)")
	redisAddr := flag.String("redis", "localhost:6379", "Redis address (for -mode redis and telemetry)")
	jobs := flag.Int("jobs", 10000, "number of jobs to enqueue")
	producers := flag.Int("producers", 50, "number of concurrent producer goroutines")
	concurrency := flag.Int("concurrency", 0, "worker concurrency label for CSV output")
	workMS := flag.Int("work-ms", 0, "simulated work_ms label for CSV output")
	csvPath := flag.String("csv", "benchmark_results.csv", "CSV file to append results to")
	summarizePath := flag.String("summarize", "", "print a README-ready median Markdown summary table for the given CSV file and exit")
	flag.Parse()

	if *summarizePath != "" {
		if err := printMedianSummary(*summarizePath); err != nil {
			log.Fatalf("failed to summarize %s: %v", *summarizePath, err)
		}
		return
	}

	if *mode != "http" && *mode != "redis" {
		log.Fatalf("invalid -mode %q: must be \"http\" or \"redis\"", *mode)
	}
	if *jobs <= 0 {
		log.Fatalf("invalid -jobs %d: must be > 0", *jobs)
	}
	if *producers <= 0 {
		log.Fatalf("invalid -producers %d: must be > 0", *producers)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var (
		enqueueFn func(ctx context.Context, seq int) (string, error)
		statsFn   func(ctx context.Context) (pending int64, processing int64, err error)
		cleanup   func()
	)

	switch *mode {
	case "http":
		baseURL := strings.TrimRight(*apiURL, "/")
		jobsEndpoint := baseURL + "/jobs"
		statsEndpoint := baseURL + "/stats"

		maxConns := *producers * 2
		if maxConns < 100 {
			maxConns = 100
		}
		client := &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        maxConns,
				MaxIdleConnsPerHost: maxConns,
				IdleConnTimeout:     90 * time.Second,
			},
		}
		cleanup = client.CloseIdleConnections

		enqueueFn = func(ctx context.Context, seq int) (string, error) {
			body := fmt.Sprintf(`{"type":"bench","payload":{"seq":%d}}`, seq)
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, jobsEndpoint, bytes.NewBufferString(body))
			if err != nil {
				return "", err
			}
			req.Header.Set("Content-Type", "application/json")

			resp, err := client.Do(req)
			if err != nil {
				return "", err
			}
			defer func() {
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}()

			if resp.StatusCode != http.StatusAccepted {
				return "", fmt.Errorf("unexpected status %d", resp.StatusCode)
			}
			var out struct {
				ID string `json:"id"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
				return "", err
			}
			return out.ID, nil
		}

		statsFn = func(ctx context.Context) (int64, int64, error) {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, statsEndpoint, nil)
			if err != nil {
				return 0, 0, err
			}
			resp, err := client.Do(req)
			if err != nil {
				return 0, 0, err
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				return 0, 0, fmt.Errorf("stats status %d", resp.StatusCode)
			}
			var st map[string]int64
			if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
				return 0, 0, err
			}
			return st["pending"], st["processing"], nil
		}

	case "redis":
		q, err := queue.NewQueueClientWithPool(ctx, *redisAddr, *producers+10)
		if err != nil {
			log.Fatalf("bench failed to connect to redis: %v", err)
		}
		cleanup = func() { _ = q.Close() }

		runID := time.Now().UnixNano()
		enqueueFn = func(ctx context.Context, seq int) (string, error) {
			id := fmt.Sprintf("bench-%d-%d", runID, seq)
			payload := fmt.Sprintf(`{"seq":%d}`, seq)
			if err := q.Enqueue(ctx, id, "bench", payload); err != nil {
				return "", err
			}
			return id, nil
		}

		statsFn = func(ctx context.Context) (int64, int64, error) {
			st, err := q.Stats(ctx)
			if err != nil {
				return 0, 0, err
			}
			return st["pending"], st["processing"], nil
		}
	}
	defer cleanup()

	telemetryRds := redis.NewClient(&redis.Options{
		Addr:        *redisAddr,
		ReadTimeout: 30 * time.Second,
	})
	defer telemetryRds.Close()

	telemetryOK := telemetryRds.Ping(ctx).Err() == nil
	if !telemetryOK {
		log.Printf("warning: could not connect to redis at %s for telemetry/latency", *redisAddr)
	}

	var (
		startCmds   int64
		hasStartCmd bool
		peakOps     atomic.Int64
	)
	if telemetryOK {
		if cmds, _, err := readRedisStats(ctx, telemetryRds); err == nil {
			startCmds = cmds
			hasStartCmd = true
		}
	}

	sampleCtx, cancelSample := context.WithCancel(ctx)
	var sampleWg sync.WaitGroup
	if telemetryOK {
		sampleWg.Add(1)
		go func() {
			defer sampleWg.Done()
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-sampleCtx.Done():
					return
				case <-ticker.C:
					_, ops, err := readRedisStats(sampleCtx, telemetryRds)
					if err != nil {
						continue
					}
					updateMax(&peakOps, ops)
				}
			}
		}()
	}

	var (
		nextSeq atomic.Int64
		failed  atomic.Int64
		wg      sync.WaitGroup
	)
	jobIDs := make([]string, *jobs)

	start := time.Now()

	for p := 0; p < *producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				seq := int(nextSeq.Add(1))
				if seq > *jobs {
					return
				}
				id, err := enqueueFn(ctx, seq)
				if err != nil {
					failed.Add(1)
					continue
				}
				jobIDs[seq-1] = id
			}
		}()
	}
	wg.Wait()

	enqueueDur := time.Since(start)
	if ctx.Err() != nil {
		cancelSample()
		sampleWg.Wait()
		log.Fatalf("benchmark interrupted during enqueue: %v", ctx.Err())
	}

	failedCount := failed.Load()
	succeeded := int64(*jobs) - failedCount

	if succeeded > 0 {
		if err := waitForDrain(ctx, statsFn); err != nil {
			cancelSample()
			sampleWg.Wait()
			log.Fatalf("benchmark interrupted waiting for drain: %v", err)
		}
	}
	drainDur := time.Since(start)

	cancelSample()
	sampleWg.Wait()

	enqueueSec := enqueueDur.Seconds()
	drainSec := drainDur.Seconds()

	// Capture Redis INFO stats strictly before measureDispatchLatency runs.
	redisPeakOpsStr := "N/A"
	redisAvgOpsStr := "N/A"
	redisCmdsPerJobStr := "N/A"
	if telemetryOK && hasStartCmd {
		if endCmds, endInstOps, err := readRedisStats(ctx, telemetryRds); err == nil {
			updateMax(&peakOps, endInstOps)
			deltaCmds := endCmds - startCmds
			if deltaCmds < 0 {
				deltaCmds = 0
			}
			redisPeakOpsStr = strconv.FormatInt(peakOps.Load(), 10)
			if drainSec > 0 {
				redisAvgOpsStr = fmt.Sprintf("%.2f", float64(deltaCmds)/drainSec)
			}
			redisCmdsPerJobStr = fmt.Sprintf("%.2f", float64(deltaCmds)/float64(*jobs))
		}
	}

	var enqueueRate, throughput float64
	if enqueueSec > 0 {
		enqueueRate = float64(succeeded) / enqueueSec
	}
	if drainSec > 0 {
		throughput = float64(succeeded) / drainSec
	}

	// Read created_at and claimed_at from Redis after drain finishes so scanning
	// does not inflate drain_sec or Redis command counts.
	p50, p95, p99 := "N/A", "N/A", "N/A"
	if telemetryOK {
		p50, p95, p99 = measureDispatchLatency(ctx, telemetryRds, jobIDs)
	}

	res := benchResult{
		Timestamp:          time.Now().UTC().Format(time.RFC3339),
		Mode:               *mode,
		Jobs:               *jobs,
		Producers:          *producers,
		WorkerConcurrency:  *concurrency,
		WorkMS:             *workMS,
		Failed:             failedCount,
		EnqueueSec:         enqueueSec,
		EnqueueJobsPerSec:  enqueueRate,
		DrainSec:           drainSec,
		ThroughputPerSec:   throughput,
		P50MS:              p50,
		P95MS:              p95,
		P99MS:              p99,
		RedisPeakOpsPerSec: redisPeakOpsStr,
		RedisAvgOpsPerSec:  redisAvgOpsStr,
		RedisCmdsPerJob:    redisCmdsPerJobStr,
	}

	if err := appendCSV(*csvPath, res); err != nil {
		log.Fatalf("failed to write CSV %s: %v", *csvPath, err)
	}

	printTable(res)
}

func updateMax(target *atomic.Int64, val int64) {
	for {
		cur := target.Load()
		if val <= cur {
			return
		}
		if target.CompareAndSwap(cur, val) {
			return
		}
	}
}

func readRedisStats(ctx context.Context, rds *redis.Client) (totalCmds int64, instOps int64, err error) {
	info, err := rds.Info(ctx, "stats").Result()
	if err != nil {
		return 0, 0, err
	}
	var gotTotal, gotInst bool
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if val, ok := strings.CutPrefix(line, "total_commands_processed:"); ok {
			if n, perr := strconv.ParseInt(val, 10, 64); perr == nil {
				totalCmds = n
				gotTotal = true
			}
		} else if val, ok := strings.CutPrefix(line, "instantaneous_ops_per_sec:"); ok {
			if n, perr := strconv.ParseInt(val, 10, 64); perr == nil {
				instOps = n
				gotInst = true
			}
		}
		if gotTotal && gotInst {
			break
		}
	}
	if !gotTotal {
		return 0, 0, errors.New("total_commands_processed missing from INFO stats")
	}
	return totalCmds, instOps, nil
}

func measureDispatchLatency(ctx context.Context, rds *redis.Client, jobIDs []string) (p50, p95, p99 string) {
	p50, p95, p99 = "N/A", "N/A", "N/A"

	ids := make([]string, 0, len(jobIDs))
	for _, id := range jobIDs {
		if id != "" {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return p50, p95, p99
	}

	latencies := make([]int64, 0, len(ids))
	const batchSize = 2000
	for i := 0; i < len(ids); i += batchSize {
		end := i + batchSize
		if end > len(ids) {
			end = len(ids)
		}
		batch := ids[i:end]

		pipe := rds.Pipeline()
		cmds := make([]*redis.SliceCmd, len(batch))
		for j, id := range batch {
			cmds[j] = pipe.HMGet(ctx, "job:"+id, "created_at", "claimed_at")
		}
		if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
			log.Printf("warning: failed reading job timestamps from redis: %v", err)
			return p50, p95, p99
		}

		for _, cmd := range cmds {
			vals, err := cmd.Result()
			if err != nil || len(vals) != 2 || vals[0] == nil || vals[1] == nil {
				continue
			}
			createdStr, ok1 := vals[0].(string)
			claimedStr, ok2 := vals[1].(string)
			if !ok1 || !ok2 {
				continue
			}
			createdAt, err1 := strconv.ParseInt(createdStr, 10, 64)
			claimedAt, err2 := strconv.ParseInt(claimedStr, 10, 64)
			if err1 != nil || err2 != nil {
				continue
			}
			diff := claimedAt - createdAt
			if diff < 0 {
				diff = 0
			}
			latencies = append(latencies, diff)
		}
	}

	if len(latencies) == 0 {
		return p50, p95, p99
	}

	slices.Sort(latencies)
	return strconv.FormatInt(percentile(latencies, 50), 10),
		strconv.FormatInt(percentile(latencies, 95), 10),
		strconv.FormatInt(percentile(latencies, 99), 10)
}

func percentile(sorted []int64, p float64) int64 {
	idx := int(math.Ceil(p/100.0*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func waitForDrain(ctx context.Context, statsFn func(context.Context) (int64, int64, error)) error {
	check := func() (bool, error) {
		pending, processing, err := statsFn(ctx)
		if err != nil {
			return false, err
		}
		return pending == 0 && processing == 0, nil
	}

	if done, err := check(); err == nil && done {
		return nil
	}

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			done, err := check()
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				continue
			}
			if done {
				return nil
			}
		}
	}
}

func appendCSV(path string, r benchResult) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return err
	}

	w := csv.NewWriter(f)
	if info.Size() == 0 {
		if err := w.Write(csvHeader); err != nil {
			return err
		}
	}

	row := []string{
		r.Timestamp,
		r.Mode,
		strconv.Itoa(r.Jobs),
		strconv.Itoa(r.Producers),
		strconv.Itoa(r.WorkerConcurrency),
		strconv.Itoa(r.WorkMS),
		strconv.FormatInt(r.Failed, 10),
		fmt.Sprintf("%.3f", r.EnqueueSec),
		fmt.Sprintf("%.2f", r.EnqueueJobsPerSec),
		fmt.Sprintf("%.3f", r.DrainSec),
		fmt.Sprintf("%.2f", r.ThroughputPerSec),
		r.P50MS,
		r.P95MS,
		r.P99MS,
		r.RedisPeakOpsPerSec,
		r.RedisAvgOpsPerSec,
		r.RedisCmdsPerJob,
	}
	if err := w.Write(row); err != nil {
		return err
	}
	w.Flush()
	return w.Error()
}

func printTable(r benchResult) {
	rows := [][2]string{
		{"Timestamp", r.Timestamp},
		{"Mode", r.Mode},
		{"Jobs", strconv.Itoa(r.Jobs)},
		{"Producers", strconv.Itoa(r.Producers)},
		{"Worker Concurrency", strconv.Itoa(r.WorkerConcurrency)},
		{"Work (ms)", strconv.Itoa(r.WorkMS)},
		{"Failed", strconv.FormatInt(r.Failed, 10)},
		{"Enqueue Duration (s)", fmt.Sprintf("%.3f", r.EnqueueSec)},
		{"Enqueue Rate (jobs/s)", fmt.Sprintf("%.2f", r.EnqueueJobsPerSec)},
		{"Drain Duration (s)", fmt.Sprintf("%.3f", r.DrainSec)},
		{"Throughput (jobs/s)", fmt.Sprintf("%.2f", r.ThroughputPerSec)},
		{"Dispatch Latency p50 (ms)", r.P50MS},
		{"Dispatch Latency p95 (ms)", r.P95MS},
		{"Dispatch Latency p99 (ms)", r.P99MS},
		{"Redis Peak Ops/s", r.RedisPeakOpsPerSec},
		{"Redis Avg Ops/s", r.RedisAvgOpsPerSec},
		{"Redis Cmds/Job", r.RedisCmdsPerJob},
	}

	kWidth, vWidth := len("Metric"), len("Value")
	for _, row := range rows {
		if len(row[0]) > kWidth {
			kWidth = len(row[0])
		}
		if len(row[1]) > vWidth {
			vWidth = len(row[1])
		}
	}

	sep := fmt.Sprintf("+-%s-+-%s-+", strings.Repeat("-", kWidth), strings.Repeat("-", vWidth))
	fmt.Println(sep)
	fmt.Printf("| %-*s | %-*s |\n", kWidth, "Metric", vWidth, "Value")
	fmt.Println(sep)
	for _, row := range rows {
		fmt.Printf("| %-*s | %*s |\n", kWidth, row[0], vWidth, row[1])
	}
	fmt.Println(sep)
}

type groupKey struct {
	Mode        string
	WorkMS      int
	Concurrency int
}

type groupAgg struct {
	Runs       int
	Jobs       []float64
	Failed     []float64
	EnqueueSec []float64
	EnqueueRPS []float64
	DrainSec   []float64
	Throughput []float64
	P50        []float64
	P95        []float64
	P99        []float64
	PeakOps    []float64
	AvgOps     []float64
	CmdsPerJob []float64
}

func printMedianSummary(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return err
	}
	if len(records) < 2 {
		return errors.New("CSV has no data rows")
	}

	colIdx := make(map[string]int, len(records[0]))
	for i, h := range records[0] {
		colIdx[strings.TrimSpace(h)] = i
	}
	get := func(row []string, name string) string {
		idx, ok := colIdx[name]
		if !ok || idx >= len(row) {
			return ""
		}
		return strings.TrimSpace(row[idx])
	}
	appendFloat := func(dst *[]float64, raw string) {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			*dst = append(*dst, v)
		}
	}

	groups := make(map[groupKey]*groupAgg)
	for _, row := range records[1:] {
		workMS, _ := strconv.Atoi(get(row, "work_ms"))
		conc, _ := strconv.Atoi(get(row, "worker_concurrency"))
		k := groupKey{
			Mode:        get(row, "mode"),
			WorkMS:      workMS,
			Concurrency: conc,
		}
		g, ok := groups[k]
		if !ok {
			g = &groupAgg{}
			groups[k] = g
		}
		g.Runs++
		appendFloat(&g.Jobs, get(row, "jobs"))
		appendFloat(&g.Failed, get(row, "failed"))
		appendFloat(&g.EnqueueSec, get(row, "enqueue_sec"))
		appendFloat(&g.EnqueueRPS, get(row, "enqueue_jobs_per_sec"))
		appendFloat(&g.DrainSec, get(row, "drain_sec"))
		appendFloat(&g.Throughput, get(row, "throughput_jobs_per_sec"))
		appendFloat(&g.P50, get(row, "p50_ms"))
		appendFloat(&g.P95, get(row, "p95_ms"))
		appendFloat(&g.P99, get(row, "p99_ms"))
		appendFloat(&g.PeakOps, get(row, "redis_peak_ops_per_sec"))
		appendFloat(&g.AvgOps, get(row, "redis_avg_ops_per_sec"))
		appendFloat(&g.CmdsPerJob, get(row, "redis_cmds_per_job"))
	}

	keys := make([]groupKey, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Mode != keys[j].Mode {
			return keys[i].Mode < keys[j].Mode
		}
		if keys[i].WorkMS != keys[j].WorkMS {
			return keys[i].WorkMS < keys[j].WorkMS
		}
		return keys[i].Concurrency < keys[j].Concurrency
	})

	headers := []string{
		"Mode",
		"Work (ms)",
		"Concurrency",
		"Runs",
		"Jobs",
		"Failed",
		"Enqueue (jobs/s)",
		"Drain (s)",
		"Throughput (jobs/s)",
		"p50 (ms)",
		"p95 (ms)",
		"p99 (ms)",
		"Peak Redis Ops/s",
		"Avg Redis Ops/s",
		"Cmds/Job",
	}

	rows := make([][]string, 0, len(keys))
	for _, k := range keys {
		g := groups[k]
		rows = append(rows, []string{
			k.Mode,
			strconv.Itoa(k.WorkMS),
			strconv.Itoa(k.Concurrency),
			strconv.Itoa(g.Runs),
			formatMedian(g.Jobs, "%.0f"),
			formatMedian(g.Failed, "%.0f"),
			formatMedian(g.EnqueueRPS, "%.2f"),
			formatMedian(g.DrainSec, "%.3f"),
			formatMedian(g.Throughput, "%.2f"),
			formatMedian(g.P50, "%.0f"),
			formatMedian(g.P95, "%.0f"),
			formatMedian(g.P99, "%.0f"),
			formatMedian(g.PeakOps, "%.0f"),
			formatMedian(g.AvgOps, "%.2f"),
			formatMedian(g.CmdsPerJob, "%.2f"),
		})
	}

	widths := make([]int, len(headers))
	for i, h := range headers {
		widths[i] = len(h)
	}
	for _, r := range rows {
		for i, cell := range r {
			if len(cell) > widths[i] {
				widths[i] = len(cell)
			}
		}
	}

	printRow := func(cells []string, rightAlignFrom int) {
		var b strings.Builder
		b.WriteString("|")
		for i, cell := range cells {
			if i >= rightAlignFrom {
				fmt.Fprintf(&b, " %*s |", widths[i], cell)
			} else {
				fmt.Fprintf(&b, " %-*s |", widths[i], cell)
			}
		}
		fmt.Println(b.String())
	}

	printRow(headers, len(headers))
	var sep strings.Builder
	sep.WriteString("|")
	for i, w := range widths {
		if i == 0 {
			fmt.Fprintf(&sep, ":%s-|", strings.Repeat("-", w))
		} else {
			fmt.Fprintf(&sep, "-%s:|", strings.Repeat("-", w))
		}
	}
	fmt.Println(sep.String())
	for _, r := range rows {
		printRow(r, 1)
	}
	return nil
}

func formatMedian(vals []float64, layout string) string {
	if len(vals) == 0 {
		return "N/A"
	}
	s := slices.Clone(vals)
	slices.Sort(s)
	n := len(s)
	var med float64
	if n%2 == 1 {
		med = s[n/2]
	} else {
		med = (s[n/2-1] + s[n/2]) / 2.0
	}
	return fmt.Sprintf(layout, med)
}
