// Command demo is an end-to-end benchmark: it runs producers and several
// worker pools (simulating separate worker nodes) against a real Redis,
// injects failures, and reports throughput, latency percentiles and retry
// recovery. It also verifies the delivery guarantees and exits non-zero if
// any check fails, so it doubles as a CI smoke test.
//
//	go run ./cmd/demo -jobs 10000 -workers 4 -concurrency 32
//
// Failure injection (decided per job from -seed, so runs are reproducible):
//   - transient: the job fails its first 1–2 attempts, then succeeds;
//   - poison:    the job always fails, exhausts its retries and is dead-lettered.
package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/internal/worker"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

type config struct {
	redisAddr   string
	jobs        int
	producers   int
	workers     int
	concurrency int
	work        time.Duration
	rate        float64
	failRate    float64
	poisonRate  float64
	maxRetries  int
	seed        uint64
	timeout     time.Duration
	format      string
	keep        bool
	verbose     bool
}

func parseFlags() config {
	var c config
	flag.StringVar(&c.redisAddr, "redis-addr", envOr("REDIS_ADDR", "localhost:6379"), "Redis address (env REDIS_ADDR)")
	flag.IntVar(&c.jobs, "jobs", 10_000, "number of jobs to enqueue")
	flag.IntVar(&c.producers, "producers", 8, "concurrent producer goroutines")
	flag.IntVar(&c.workers, "workers", 4, "worker pools (simulated worker nodes)")
	flag.IntVar(&c.concurrency, "concurrency", 32, "concurrent jobs per worker pool")
	flag.Float64Var(&c.rate, "rate", 0, "enqueue rate in jobs/s for a steady load (0 = enqueue everything at once, a burst)")
	flag.DurationVar(&c.work, "work", time.Millisecond, "mean simulated work per job (uniform in [0, 2×work])")
	flag.Float64Var(&c.failRate, "fail-rate", 0.10, "fraction of jobs that fail transiently (1–2 times) before succeeding")
	flag.Float64Var(&c.poisonRate, "poison-rate", 0.005, "fraction of jobs that always fail and must be dead-lettered")
	flag.IntVar(&c.maxRetries, "max-retries", 3, "retry budget per job (must exceed 2 for transient jobs to recover)")
	flag.Uint64Var(&c.seed, "seed", 42, "seed for failure injection and work durations")
	flag.DurationVar(&c.timeout, "timeout", 3*time.Minute, "give up if jobs haven't all finished by then")
	flag.StringVar(&c.format, "format", "text", "output format: text | json | markdown")
	flag.BoolVar(&c.keep, "keep", false, "keep the demo's Redis keys afterwards (default: delete them)")
	flag.BoolVar(&c.verbose, "v", false, "log worker activity")
	flag.Parse()
	return c
}

// payload is what each demo job carries.
type payload struct {
	Seq       int   `json:"seq"`
	FailTimes int   `json:"fail_times"` // attempts that will fail before success
	WorkUS    int64 `json:"work_us"`
}

const poisonFailTimes = 1 << 30

// result is the benchmark outcome; it is also the -format json document.
type result struct {
	Config struct {
		Jobs        int     `json:"jobs"`
		Workers     int     `json:"workers"`
		Concurrency int     `json:"concurrency"`
		WorkMS      float64 `json:"work_ms"`
		Rate        float64 `json:"rate"` // 0 = burst
		FailRate    float64 `json:"fail_rate"`
		PoisonRate  float64 `json:"poison_rate"`
		MaxRetries  int     `json:"max_retries"`
	} `json:"config"`

	EnqueueSeconds   float64 `json:"enqueue_seconds"`
	EnqueuePerSecond float64 `json:"enqueue_per_second"`
	TotalSeconds     float64 `json:"total_seconds"`
	Throughput       float64 `json:"throughput_jobs_per_second"`

	Latency struct {
		All          percentiles `json:"all"`
		FirstAttempt percentiles `json:"first_attempt"`
		AfterRetry   percentiles `json:"after_retry"`
	} `json:"latency_ms"`

	Succeeded          int64 `json:"succeeded"`
	DeadLettered       int64 `json:"dead_lettered"`
	PlannedTransient   int   `json:"planned_transient"`
	PlannedPoison      int   `json:"planned_poison"`
	Recovered          int   `json:"recovered_after_retry"`
	FailedAttempts     int64 `json:"failed_attempts"`
	DuplicateSuccesses int   `json:"duplicate_successes"`

	Checks []check `json:"checks"`
}

type percentiles struct {
	N   int     `json:"n"`
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

type check struct {
	Name string `json:"name"`
	OK   bool   `json:"ok"`
}

func main() {
	cfg := parseFlags()
	res, err := run(context.Background(), cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "demo:", err)
		os.Exit(1)
	}
	switch cfg.format {
	case "json":
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)
	case "markdown":
		printMarkdown(os.Stdout, res)
	default:
		printText(os.Stdout, cfg, res)
	}
	for _, c := range res.Checks {
		if !c.OK {
			os.Exit(2)
		}
	}
}

// completion records one successful execution.
type completion struct {
	seq      int
	attempts int
	latency  time.Duration
}

func run(ctx context.Context, cfg config) (*result, error) {
	if cfg.jobs <= 0 || cfg.workers <= 0 || cfg.concurrency <= 0 || cfg.producers <= 0 {
		return nil, errors.New("-jobs, -workers, -concurrency and -producers must be positive")
	}
	if cfg.failRate < 0 || cfg.poisonRate < 0 || cfg.failRate+cfg.poisonRate > 1 {
		return nil, errors.New("-fail-rate and -poison-rate must be non-negative and sum to at most 1")
	}
	if cfg.maxRetries < 2 && cfg.failRate > 0 {
		return nil, errors.New("-max-retries must be at least 2 for transient failures to recover")
	}

	rdb := redis.NewClient(&redis.Options{Addr: cfg.redisAddr, PoolSize: cfg.workers*4 + cfg.producers*2})
	var suffix [4]byte
	_, _ = rand.Read(suffix[:])
	prefix := "tqdemo:" + hex.EncodeToString(suffix[:])
	broker := queue.NewRedisBroker(rdb, queue.Options{
		Prefix:             prefix,
		CompletedRetention: -1, // don't keep 10k completed hashes around
		PollInterval:       20 * time.Millisecond,
	})
	defer func() { _ = broker.Close() }()
	if err := broker.Ping(ctx); err != nil {
		return nil, fmt.Errorf("redis at %s: %w (start it with `make up` or `docker compose up -d redis`)", cfg.redisAddr, err)
	}
	if !cfg.keep {
		defer cleanup(context.WithoutCancel(ctx), rdb, prefix)
	}

	// ---- plan the workload deterministically --------------------------------
	rng := mrand.New(mrand.NewPCG(cfg.seed, cfg.seed^0x9e3779b97f4a7c15)) //nolint:gosec // reproducible simulation, not security
	plan := make([]payload, cfg.jobs)
	res := &result{}
	for i := range plan {
		p := payload{Seq: i, WorkUS: rng.Int64N(int64(2*cfg.work/time.Microsecond) + 1)}
		switch r := rng.Float64(); {
		case r < cfg.poisonRate:
			p.FailTimes = poisonFailTimes
			res.PlannedPoison++
		case r < cfg.poisonRate+cfg.failRate:
			p.FailTimes = 1 + rng.IntN(2)
			res.PlannedTransient++
		}
		plan[i] = p
	}

	// ---- workers --------------------------------------------------------------
	var (
		mu          sync.Mutex
		completions = make([]completion, 0, cfg.jobs)
		succeeded   atomic.Int64
		failed      atomic.Int64
	)
	handler := worker.HandlerFunc(func(ctx context.Context, j *job.Job) error {
		var p payload
		if err := j.Decode(&p); err != nil {
			return worker.Permanent(err)
		}
		if p.WorkUS > 0 {
			t := time.NewTimer(time.Duration(p.WorkUS) * time.Microsecond)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			}
		}
		if j.RetryCount < p.FailTimes {
			failed.Add(1)
			return fmt.Errorf("simulated failure (attempt %d)", j.RetryCount+1)
		}
		c := completion{seq: p.Seq, attempts: j.RetryCount + 1, latency: time.Since(j.CreatedAt)}
		mu.Lock()
		completions = append(completions, c)
		mu.Unlock()
		succeeded.Add(1)
		return nil
	})

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if cfg.verbose {
		logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	workCtx, stopWorkers := context.WithCancel(ctx)
	var pools sync.WaitGroup
	for i := range cfg.workers {
		pool := worker.NewPool(broker, handler, worker.Config{
			WorkerID:          fmt.Sprintf("demo-worker-%d", i+1),
			Concurrency:       cfg.concurrency,
			DequeueWait:       100 * time.Millisecond,
			SchedulerInterval: 25 * time.Millisecond,
			// Fast backoff so the demo finishes quickly: 50ms, 100ms, 200ms… +≤50% jitter.
			RetryPolicy:     worker.ExponentialBackoff{Base: 50 * time.Millisecond, Max: 2 * time.Second, Jitter: 0.5},
			ShutdownTimeout: 10 * time.Second,
			Logger:          logger,
		})
		pools.Add(1)
		go func() {
			defer pools.Done()
			_ = pool.Run(workCtx)
		}()
	}
	defer func() {
		stopWorkers()
		pools.Wait()
	}()

	// ---- producers ------------------------------------------------------------
	start := time.Now()
	next := atomic.Int64{}
	var produce sync.WaitGroup
	errc := make(chan error, cfg.producers)
	for range cfg.producers {
		produce.Add(1)
		go func() {
			defer produce.Done()
			for {
				i := int(next.Add(1)) - 1
				if i >= cfg.jobs {
					return
				}
				if cfg.rate > 0 { // open-loop pacing: job i is due at start + i/rate
					due := start.Add(time.Duration(float64(i) / cfg.rate * float64(time.Second)))
					time.Sleep(time.Until(due))
				}
				j, err := job.New("demo:work", plan[i], job.WithMaxRetries(cfg.maxRetries))
				if err == nil {
					err = broker.Enqueue(ctx, j)
				}
				if err != nil {
					errc <- fmt.Errorf("enqueue job %d: %w", i, err)
					return
				}
			}
		}()
	}
	produce.Wait()
	enqueueDur := time.Since(start)
	close(errc)
	if err := <-errc; err != nil {
		return nil, err
	}

	// ---- wait for every job to reach a terminal state -------------------------
	deadline := time.Now().Add(cfg.timeout)
	var dead int64
	for {
		st, err := broker.Stats(ctx, job.DefaultQueue)
		if err != nil {
			return nil, fmt.Errorf("stats: %w", err)
		}
		dead = st.Dead
		if succeeded.Load()+dead >= int64(cfg.jobs) && st.Pending == 0 && st.Active == 0 && st.Scheduled == 0 {
			break
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	total := time.Since(start)

	// ---- analyse ----------------------------------------------------------------
	mu.Lock()
	defer mu.Unlock()
	res.Config.Jobs, res.Config.Workers, res.Config.Concurrency = cfg.jobs, cfg.workers, cfg.concurrency
	res.Config.WorkMS = float64(cfg.work) / float64(time.Millisecond)
	res.Config.Rate = cfg.rate
	res.Config.FailRate, res.Config.PoisonRate, res.Config.MaxRetries = cfg.failRate, cfg.poisonRate, cfg.maxRetries
	res.EnqueueSeconds = enqueueDur.Seconds()
	res.EnqueuePerSecond = float64(cfg.jobs) / enqueueDur.Seconds()
	res.TotalSeconds = total.Seconds()
	res.Succeeded, res.DeadLettered, res.FailedAttempts = succeeded.Load(), dead, failed.Load()
	res.Throughput = float64(res.Succeeded+res.DeadLettered) / total.Seconds()

	// Per job: how many times it succeeded (>1 = at-least-once redelivery)
	// and on which attempt it first did.
	type outcome struct{ successes, firstAttempt int }
	byJob := make(map[int]*outcome, len(completions))
	var all, first, retried []time.Duration
	for _, c := range completions {
		all = append(all, c.latency)
		if c.attempts == 1 {
			first = append(first, c.latency)
		} else {
			retried = append(retried, c.latency)
		}
		o := byJob[c.seq]
		if o == nil {
			o = &outcome{firstAttempt: c.attempts}
			byJob[c.seq] = o
		}
		o.successes++
		o.firstAttempt = min(o.firstAttempt, c.attempts)
	}
	firstTry := 0
	for _, o := range byJob {
		res.DuplicateSuccesses += o.successes - 1
		if o.firstAttempt > 1 {
			res.Recovered++
		} else {
			firstTry++
		}
	}
	res.Latency.All, res.Latency.FirstAttempt, res.Latency.AfterRetry = pct(all), pct(first), pct(retried)

	healthy := cfg.jobs - res.PlannedTransient - res.PlannedPoison
	res.Checks = []check{
		{"every job reached a terminal state (no lost jobs)", len(byJob)+int(res.DeadLettered) == cfg.jobs},
		{"every transient failure recovered via retry", res.Recovered == res.PlannedTransient},
		{"only poison jobs were dead-lettered", int(res.DeadLettered) == res.PlannedPoison},
		{"healthy jobs succeeded on the first attempt", firstTry == healthy},
	}
	return res, nil
}

func pct(ds []time.Duration) percentiles {
	if len(ds) == 0 {
		return percentiles{}
	}
	slices.Sort(ds)
	at := func(q float64) float64 {
		i := min(int(q*float64(len(ds))), len(ds)-1)
		return float64(ds[i]) / float64(time.Millisecond)
	}
	return percentiles{N: len(ds), P50: at(0.50), P95: at(0.95), P99: at(0.99), Max: at(1)}
}

// cleanup deletes the run's keys. It takes a detached context so it still
// runs when the demo is interrupted.
func cleanup(ctx context.Context, rdb *redis.Client, prefix string) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var batch []string
	for key := range rdb.Scan(ctx, 0, prefix+":*", 1000).Iterator().Vals(ctx) {
		batch = append(batch, key)
		if len(batch) == 1000 {
			rdb.Unlink(ctx, batch...)
			batch = batch[:0]
		}
	}
	if len(batch) > 0 {
		rdb.Unlink(ctx, batch...)
	}
}

// ---- output -------------------------------------------------------------------

func printText(w io.Writer, cfg config, r *result) {
	p := func(format string, a ...any) { _, _ = fmt.Fprintf(w, format, a...) }
	lat := func(name string, x percentiles) {
		if x.N == 0 {
			p("  %-16s  (none)\n", name)
			return
		}
		p("  %-16s  p50 %7s   p95 %7s   p99 %7s   max %7s   (n=%d)\n",
			name, ms(x.P50), ms(x.P95), ms(x.P99), ms(x.Max), x.N)
	}

	load := "burst (all enqueued at once)"
	if cfg.rate > 0 {
		load = fmt.Sprintf("steady %s jobs/s", commas(int(cfg.rate)))
	}
	p("\ntaskqueue demo: %s jobs · %s · %d workers × %d concurrency · ~%s simulated work · redis %s\n",
		commas(cfg.jobs), load, cfg.workers, cfg.concurrency, cfg.work, cfg.redisAddr)
	p("failure injection: %.1f%% transient (fail 1–2×, then succeed) · %.1f%% poison (always fail) · max %d retries\n\n",
		cfg.failRate*100, cfg.poisonRate*100, cfg.maxRetries)

	p("Throughput\n")
	p("  enqueue           %s jobs in %.2fs  (%s jobs/s)\n", commas(cfg.jobs), r.EnqueueSeconds, commas(int(r.EnqueuePerSecond)))
	p("  end-to-end        %s jobs in %.2fs  (%s jobs/s, including retry backoff)\n\n",
		commas(int(r.Succeeded+r.DeadLettered)), r.TotalSeconds, commas(int(r.Throughput)))

	p("Latency: enqueue → completed (ms)\n")
	lat("all successes", r.Latency.All)
	lat("first attempt", r.Latency.FirstAttempt)
	lat("after retries", r.Latency.AfterRetry)

	p("\nFailure recovery\n")
	p("  transient-failure jobs     %6s\n", commas(r.PlannedTransient))
	p("  recovered after retry      %6s  (%.1f%%)\n", commas(r.Recovered), ratio(r.Recovered, r.PlannedTransient))
	p("  failed attempts (retried)  %6s\n", commas(int(r.FailedAttempts)))
	p("  dead-lettered              %6s  (expected %s poison jobs)\n", commas(int(r.DeadLettered)), commas(r.PlannedPoison))
	p("  duplicate executions       %6s  (at-least-once redeliveries)\n\n", commas(r.DuplicateSuccesses))

	p("Checks\n")
	for _, c := range r.Checks {
		mark := "✓"
		if !c.OK {
			mark = "✗"
		}
		p("  %s %s\n", mark, c.Name)
	}
	p("\n")
}

func printMarkdown(w io.Writer, r *result) {
	p := func(format string, a ...any) { _, _ = fmt.Fprintf(w, format, a...) }
	load := "burst"
	if r.Config.Rate > 0 {
		load = commas(int(r.Config.Rate)) + "/s"
	}
	p("| Jobs | Load | Workers × concurrency | Failure mix | Throughput (jobs/s) | p50 | p95 | p99 | Recovered | Dead-lettered |\n")
	p("|---:|---|---|---|---:|---:|---:|---:|---:|---:|\n")
	p("| %s | %s | %d × %d | %.0f%% transient, %.1f%% poison | %s | %s | %s | %s | %s / %s | %s / %s |\n",
		commas(r.Config.Jobs), load, r.Config.Workers, r.Config.Concurrency,
		r.Config.FailRate*100, r.Config.PoisonRate*100, commas(int(r.Throughput)),
		ms(r.Latency.All.P50), ms(r.Latency.All.P95), ms(r.Latency.All.P99),
		commas(r.Recovered), commas(r.PlannedTransient), commas(int(r.DeadLettered)), commas(r.PlannedPoison))
	p("\n")
	for _, c := range r.Checks {
		mark := "✅"
		if !c.OK {
			mark = "❌"
		}
		p("- %s %s\n", mark, c.Name)
	}
}

func ms(v float64) string {
	if v >= 100 {
		return fmt.Sprintf("%.0fms", v)
	}
	return fmt.Sprintf("%.1fms", v)
}

func ratio(a, b int) float64 {
	if b == 0 {
		return 100
	}
	return 100 * float64(a) / float64(b)
}

func commas(n int) string {
	s := fmt.Sprint(n)
	var b strings.Builder
	for i, ch := range s {
		if i > 0 && (len(s)-i)%3 == 0 && s[0] != '-' {
			b.WriteByte(',')
		}
		b.WriteRune(ch)
	}
	return b.String()
}

func envOr(key, def string) string {
	return cmp.Or(os.Getenv(key), def)
}
