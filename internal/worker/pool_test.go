package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// noBackoff retries immediately so tests don't sleep.
var noBackoff = ExponentialBackoff{}

func newBroker(t *testing.T, opts queue.Options) *queue.RedisBroker {
	t.Helper()
	mr := miniredis.RunT(t)
	if opts.PollInterval == 0 {
		opts.PollInterval = 5 * time.Millisecond
	}
	b := queue.NewRedisBroker(redis.NewClient(&redis.Options{Addr: mr.Addr()}), opts)
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func enqueue(t *testing.T, b queue.Producer, typ string, opts ...job.Option) *job.Job {
	t.Helper()
	j, err := job.New(typ, map[string]string{}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Enqueue(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	return j
}

// startPool runs the pool, including its built-in scheduler poller (fast
// tick), in the background. stop() cancels the context and returns Run's
// error.
func startPool(t *testing.T, b *queue.RedisBroker, h Handler, cfg Config) (stop func() error) {
	t.Helper()
	_, stop = startPoolP(t, b, h, cfg)
	return stop
}

func startPoolP(t *testing.T, b *queue.RedisBroker, h Handler, cfg Config) (*Pool, func() error) {
	t.Helper()
	cfg.Logger = quiet
	cfg.DequeueWait = 20 * time.Millisecond
	if cfg.SchedulerInterval == 0 {
		cfg.SchedulerInterval = 10 * time.Millisecond
	}
	if cfg.RetryPolicy == nil {
		cfg.RetryPolicy = noBackoff
	}
	ctx, cancel := context.WithCancel(context.Background())
	pool := NewPool(b, h, cfg)
	errc := make(chan error, 1)
	go func() { errc <- pool.Run(ctx) }()

	var once atomic.Bool
	stop := func() error {
		if !once.CompareAndSwap(false, true) {
			return nil
		}
		cancel()
		select {
		case err := <-errc:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("pool did not stop")
			return nil
		}
	}
	t.Cleanup(func() { _ = stop() })
	return pool, stop
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func status(t *testing.T, b *queue.RedisBroker, id string) *job.Job {
	t.Helper()
	j, err := b.Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestPool_BoundedConcurrencyProcessesEverything(t *testing.T) {
	b := newBroker(t, queue.Options{})
	const n, limit = 40, 4
	var running, peak, done atomic.Int64
	mux := NewMux()
	mux.RegisterFunc("work", func(context.Context, *job.Job) error {
		cur := running.Add(1)
		for {
			p := peak.Load()
			if cur <= p || peak.CompareAndSwap(p, cur) {
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
		running.Add(-1)
		done.Add(1)
		return nil
	})
	for range n {
		enqueue(t, b, "work")
	}
	stop := startPool(t, b, mux, Config{Concurrency: limit})
	eventually(t, "all jobs done", func() bool { return done.Load() == n })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if p := peak.Load(); p > limit || p < 2 {
		t.Fatalf("peak concurrency = %d, want in [2, %d]", p, limit)
	}
	if s, _ := b.Stats(context.Background(), job.DefaultQueue); s.Pending+s.Active+s.Scheduled+s.Dead != 0 {
		t.Fatalf("leftover jobs: %+v", s)
	}
}

func TestPool_RoutesMultipleTypes(t *testing.T) {
	b := newBroker(t, queue.Options{})
	var emails, images atomic.Int64
	mux := NewMux()
	mux.RegisterFunc("email:send", func(context.Context, *job.Job) error { emails.Add(1); return nil })
	mux.RegisterFunc("image:resize", func(context.Context, *job.Job) error { images.Add(1); return nil })
	enqueue(t, b, "email:send")
	enqueue(t, b, "image:resize")
	enqueue(t, b, "image:resize")
	unknown := enqueue(t, b, "video:transcode", job.WithMaxRetries(5))

	startPool(t, b, mux, Config{Concurrency: 2})
	eventually(t, "handlers ran", func() bool { return emails.Load() == 1 && images.Load() == 2 })
	eventually(t, "unknown type dead-lettered", func() bool {
		return status(t, b, unknown.ID).Status == job.StatusDead
	})
	if got := status(t, b, unknown.ID); got.RetryCount != 0 || !strings.Contains(got.LastError, "no handler") {
		t.Fatalf("unknown type should skip retries: %+v", got)
	}
}

func TestPool_RetriesUntilSuccess(t *testing.T) {
	b := newBroker(t, queue.Options{})
	var attempts atomic.Int64
	h := HandlerFunc(func(context.Context, *job.Job) error {
		if attempts.Add(1) < 3 {
			return errors.New("transient")
		}
		return nil
	})
	j := enqueue(t, b, "flaky", job.WithMaxRetries(5))
	startPool(t, b, h, Config{Concurrency: 1})
	eventually(t, "completed", func() bool { return status(t, b, j.ID).Status == job.StatusCompleted })
	if got := status(t, b, j.ID); got.RetryCount != 2 || got.LastError != "transient" {
		t.Fatalf("got %+v", got)
	}
}

func TestPool_RetriesExhaustedDeadLetters(t *testing.T) {
	b := newBroker(t, queue.Options{})
	var attempts atomic.Int64
	h := HandlerFunc(func(context.Context, *job.Job) error {
		return fmt.Errorf("attempt %d failed", attempts.Add(1))
	})
	j := enqueue(t, b, "bad", job.WithMaxRetries(2))
	before := time.Now()
	startPool(t, b, h, Config{Concurrency: 1})
	eventually(t, "dead", func() bool { return status(t, b, j.ID).Status == job.StatusDead })
	time.Sleep(50 * time.Millisecond) // would expose a 4th attempt
	if attempts.Load() != 3 {
		t.Fatalf("attempts = %d, want 3 (1 + 2 retries)", attempts.Load())
	}
	dead, err := b.ListDead(context.Background(), job.DefaultQueue, 0, 10)
	if err != nil || len(dead) != 1 {
		t.Fatalf("ListDead = %v, %v", dead, err)
	}
	d := dead[0]
	if d.ID != j.ID || d.RetryCount != 2 || d.LastError != "attempt 3 failed" ||
		d.FailedAt.Before(before.Truncate(time.Millisecond)) || d.FailedAt.After(time.Now()) {
		t.Fatalf("DLQ entry lost failure details: %+v", d)
	}
}

func TestPool_PermanentErrorSkipsRetries(t *testing.T) {
	b := newBroker(t, queue.Options{})
	var attempts atomic.Int64
	h := HandlerFunc(func(context.Context, *job.Job) error {
		attempts.Add(1)
		return Permanent(errors.New("invalid payload"))
	})
	j := enqueue(t, b, "bad", job.WithMaxRetries(5))
	startPool(t, b, h, Config{Concurrency: 1})
	eventually(t, "dead", func() bool { return status(t, b, j.ID).Status == job.StatusDead })
	time.Sleep(50 * time.Millisecond)
	if attempts.Load() != 1 {
		t.Fatalf("attempts = %d, want 1", attempts.Load())
	}
}

func TestPool_PanicIsRecoveredAndRetried(t *testing.T) {
	b := newBroker(t, queue.Options{})
	var attempts atomic.Int64
	h := HandlerFunc(func(context.Context, *job.Job) error {
		if attempts.Add(1) == 1 {
			panic("nil map write")
		}
		return nil
	})
	j := enqueue(t, b, "panicky")
	startPool(t, b, h, Config{Concurrency: 1})
	eventually(t, "completed", func() bool { return status(t, b, j.ID).Status == job.StatusCompleted })
	if got := status(t, b, j.ID); !strings.Contains(got.LastError, "handler panic: nil map write") {
		t.Fatalf("last_error = %q", got.LastError)
	}
}

func TestPool_JobTimeoutIsRetryable(t *testing.T) {
	b := newBroker(t, queue.Options{})
	var attempts atomic.Int64
	h := HandlerFunc(func(ctx context.Context, _ *job.Job) error {
		if attempts.Add(1) == 1 {
			<-ctx.Done() // hang until the per-job timeout fires
			return ctx.Err()
		}
		return nil
	})
	j := enqueue(t, b, "slow")
	startPool(t, b, h, Config{Concurrency: 1, JobTimeout: 30 * time.Millisecond})
	eventually(t, "completed", func() bool { return status(t, b, j.ID).Status == job.StatusCompleted })
	if got := status(t, b, j.ID); got.RetryCount != 1 ||
		got.LastError != "job timed out after 30ms: context deadline exceeded" {
		t.Fatalf("got retry_count=%d last_error=%q", got.RetryCount, got.LastError)
	}
}

func TestPool_GracefulShutdownFinishesInFlightJobs(t *testing.T) {
	b := newBroker(t, queue.Options{})
	started := make(chan struct{}, 10)
	var finished atomic.Int64
	h := HandlerFunc(func(ctx context.Context, _ *job.Job) error {
		started <- struct{}{}
		select {
		case <-time.After(200 * time.Millisecond):
			finished.Add(1)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	a, c := enqueue(t, b, "long"), enqueue(t, b, "long")
	stop := startPool(t, b, h, Config{Concurrency: 2, ShutdownTimeout: 5 * time.Second})
	<-started
	<-started

	// Jobs enqueued after the signal must not be picked up.
	errc := make(chan error, 1)
	go func() { errc <- stop() }()
	time.Sleep(20 * time.Millisecond)
	late := enqueue(t, b, "long")

	if err := <-errc; err != nil {
		t.Fatalf("Run = %v, want nil after clean drain", err)
	}
	if finished.Load() != 2 {
		t.Fatalf("finished = %d, want 2: in-flight jobs were interrupted", finished.Load())
	}
	for _, id := range []string{a.ID, c.ID} {
		if s := status(t, b, id).Status; s != job.StatusCompleted {
			t.Fatalf("job %s status = %s", id, s)
		}
	}
	if s := status(t, b, late.ID).Status; s != job.StatusPending {
		t.Fatalf("late job status = %s, want pending (not started)", s)
	}
}

func TestPool_ShutdownTimeoutRequeuesWithoutPenalty(t *testing.T) {
	b := newBroker(t, queue.Options{})
	started := make(chan struct{})
	h := HandlerFunc(func(ctx context.Context, _ *job.Job) error {
		close(started)
		<-ctx.Done() // cooperative, but slower than the shutdown timeout
		return ctx.Err()
	})
	j := enqueue(t, b, "stuck")
	stop := startPool(t, b, h, Config{Concurrency: 1, ShutdownTimeout: 50 * time.Millisecond})
	<-started
	if err := stop(); !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("Run = %v, want ErrShutdownTimeout", err)
	}
	got := status(t, b, j.ID)
	if got.Status != job.StatusPending || got.RetryCount != 0 {
		t.Fatalf("aborted job should be requeued with no attempt counted: %+v", got)
	}
}

func TestPool_HeartbeatKeepsLongJobLeased(t *testing.T) {
	b := newBroker(t, queue.Options{VisibilityTimeout: 100 * time.Millisecond})
	var calls atomic.Int64
	h := HandlerFunc(func(context.Context, *job.Job) error {
		calls.Add(1)
		time.Sleep(400 * time.Millisecond) // 4x the visibility timeout
		return nil
	})
	j := enqueue(t, b, "long")
	startPool(t, b, h, Config{
		Concurrency:       2,
		HeartbeatInterval: 25 * time.Millisecond,
		LeaseExtension:    100 * time.Millisecond,
	})
	eventually(t, "completed", func() bool { return status(t, b, j.ID).Status == job.StatusCompleted })
	if calls.Load() != 1 || status(t, b, j.ID).RetryCount != 0 {
		t.Fatalf("job was redelivered despite heartbeats (calls=%d)", calls.Load())
	}
}

func TestPool_LeaseLostCancelsHandlerAndLeavesJobAlone(t *testing.T) {
	b := newBroker(t, queue.Options{VisibilityTimeout: 30 * time.Millisecond})
	cancelled := make(chan struct{})
	var calls atomic.Int64
	h := HandlerFunc(func(ctx context.Context, _ *job.Job) error {
		if calls.Add(1) > 1 {
			return nil // redelivery succeeds
		}
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	})
	j := enqueue(t, b, "x", job.WithMaxRetries(3))
	// Heartbeat slower than the lease: the scheduler reaps first, then the
	// heartbeat discovers the loss and cancels the handler.
	startPool(t, b, h, Config{
		Concurrency:       2,
		HeartbeatInterval: 150 * time.Millisecond,
		LeaseExtension:    time.Second,
	})
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not cancelled after losing its lease")
	}
	eventually(t, "redelivered and completed", func() bool {
		return status(t, b, j.ID).Status == job.StatusCompleted
	})
	if got := status(t, b, j.ID); got.RetryCount != 1 || !strings.Contains(got.LastError, "lease expired") {
		t.Fatalf("got %+v", got)
	}
}

// flakyConsumer fails every Dequeue until healthy is set.
type flakyConsumer struct {
	queue.Consumer
	healthy atomic.Bool
	calls   atomic.Int64
}

func (f *flakyConsumer) Dequeue(ctx context.Context, wait time.Duration, qs ...string) (*job.Job, error) {
	f.calls.Add(1)
	if !f.healthy.Load() {
		return nil, errors.New("connection refused")
	}
	return f.Consumer.Dequeue(ctx, wait, qs...)
}

func TestPool_SurvivesBrokerOutage(t *testing.T) {
	b := newBroker(t, queue.Options{})
	fc := &flakyConsumer{Consumer: b}
	var done atomic.Int64
	h := HandlerFunc(func(context.Context, *job.Job) error { done.Add(1); return nil })
	enqueue(t, b, "x")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() {
		errc <- NewPool(fc, h, Config{Concurrency: 1, Logger: quiet, DequeueWait: 10 * time.Millisecond}).Run(ctx)
	}()
	time.Sleep(300 * time.Millisecond)
	if c := fc.calls.Load(); c > 6 {
		t.Fatalf("dequeue called %d times during outage: no backoff", c)
	}
	fc.healthy.Store(true)
	eventually(t, "job processed after recovery", func() bool { return done.Load() == 1 })
	cancel()
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// ---- retry backoff, delayed jobs, timeouts ------------------------------------

// recordingPolicy wraps a RetryPolicy and records the retryCounts it saw.
type recordingPolicy struct {
	RetryPolicy
	mu   sync.Mutex
	seen []int
}

func (r *recordingPolicy) Backoff(n int) time.Duration {
	r.mu.Lock()
	r.seen = append(r.seen, n)
	r.mu.Unlock()
	return r.RetryPolicy.Backoff(n)
}

func TestPool_RetryBackoffIsExponentialAndHonoured(t *testing.T) {
	b := newBroker(t, queue.Options{})
	var mu sync.Mutex
	var runs []time.Time
	h := HandlerFunc(func(context.Context, *job.Job) error {
		mu.Lock()
		defer mu.Unlock()
		runs = append(runs, time.Now())
		if len(runs) < 4 {
			return errors.New("transient")
		}
		return nil
	})
	const base = 80 * time.Millisecond
	policy := &recordingPolicy{RetryPolicy: ExponentialBackoff{Base: base}} // no jitter: exact delays
	j := enqueue(t, b, "flaky", job.WithMaxRetries(5))
	startPool(t, b, h, Config{Concurrency: 1, RetryPolicy: policy})

	eventually(t, "completed", func() bool { return status(t, b, j.ID).Status == job.StatusCompleted })
	mu.Lock()
	defer mu.Unlock()
	policy.mu.Lock()
	defer policy.mu.Unlock()
	if fmt.Sprint(policy.seen) != "[0 1 2]" {
		t.Fatalf("Backoff called with retryCounts %v, want [0 1 2]", policy.seen)
	}
	// Gaps between attempts must be at least base*2^n; the poller tick
	// (10ms) and scheduling add a little on top.
	for n, want := range []time.Duration{base, 2 * base, 4 * base} {
		gap := runs[n+1].Sub(runs[n])
		if gap < want || gap > want+250*time.Millisecond {
			t.Errorf("gap before retry %d = %v, want ≈ %v", n+1, gap, want)
		}
	}
}

func TestPool_FailedJobWaitsInScheduledSet(t *testing.T) {
	b := newBroker(t, queue.Options{})
	var calls atomic.Int64
	h := HandlerFunc(func(context.Context, *job.Job) error {
		calls.Add(1)
		return errors.New("nope")
	})
	j := enqueue(t, b, "x", job.WithMaxRetries(3))
	startPool(t, b, h, Config{Concurrency: 1, RetryPolicy: ConstantBackoff(time.Hour)})
	eventually(t, "retry scheduled", func() bool { return status(t, b, j.ID).Status == job.StatusRetrying })
	time.Sleep(100 * time.Millisecond) // many poller ticks
	s, _ := b.Stats(context.Background(), job.DefaultQueue)
	if calls.Load() != 1 || s.Scheduled != 1 || s.Pending != 0 {
		t.Fatalf("calls=%d stats=%+v: job ran again before its backoff elapsed", calls.Load(), s)
	}
	if due := status(t, b, j.ID).ScheduledAt; time.Until(due) < 59*time.Minute {
		t.Fatalf("retry due at %v, want ~1h from now", due)
	}
}

func TestPool_DelayedJobsRunWhenDue(t *testing.T) {
	b := newBroker(t, queue.Options{})
	ran := make(chan time.Time, 2)
	h := HandlerFunc(func(context.Context, *job.Job) error { ran <- time.Now(); return nil })
	startPool(t, b, h, Config{Concurrency: 2})

	ctx := context.Background()
	in, _ := job.New("x", nil)
	at, _ := job.New("x", nil)
	start := time.Now()
	if err := b.EnqueueIn(ctx, in, 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := b.EnqueueAt(ctx, at, start.Add(300*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if s, _ := b.Stats(ctx, job.DefaultQueue); s.Scheduled != 2 {
		t.Fatalf("stats %+v", s)
	}
	first, second := <-ran, <-ran
	if d := first.Sub(start); d < 200*time.Millisecond || d > 450*time.Millisecond {
		t.Errorf("EnqueueIn(200ms) ran after %v", d)
	}
	if d := second.Sub(start); d < 300*time.Millisecond || d > 550*time.Millisecond {
		t.Errorf("EnqueueAt(+300ms) ran after %v", d)
	}
}

func TestPool_PerJobTimeoutOverridesDefault(t *testing.T) {
	b := newBroker(t, queue.Options{})
	h := HandlerFunc(func(ctx context.Context, _ *job.Job) error {
		<-ctx.Done()
		return ctx.Err()
	})
	j := enqueue(t, b, "slow", job.WithTimeout(40*time.Millisecond), job.WithMaxRetries(0))
	start := time.Now()
	startPool(t, b, h, Config{Concurrency: 1, JobTimeout: time.Hour})
	eventually(t, "dead", func() bool { return status(t, b, j.ID).Status == job.StatusDead })
	if el := time.Since(start); el > time.Second {
		t.Fatalf("per-job timeout ignored: took %v", el)
	}
	if got := status(t, b, j.ID).LastError; !strings.HasPrefix(got, "job timed out after 40ms") {
		t.Fatalf("last_error = %q", got)
	}
}

func TestPool_HungHandlerIsAbandonedAndSlotFreed(t *testing.T) {
	b := newBroker(t, queue.Options{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) }) // let the leaked goroutine exit
	var healthy atomic.Int64
	mux := NewMux()
	mux.RegisterFunc("hang", func(context.Context, *job.Job) error {
		<-release // ignores its context entirely
		return nil
	})
	mux.RegisterFunc("ok", func(context.Context, *job.Job) error { healthy.Add(1); return nil })

	hung := enqueue(t, b, "hang", job.WithMaxRetries(0))
	pool, _ := startPoolP(t, b, mux, Config{
		Concurrency:      1, // the hung job holds the only slot...
		JobTimeout:       30 * time.Millisecond,
		HardTimeoutGrace: 50 * time.Millisecond,
	})
	eventually(t, "hung job dead-lettered", func() bool { return status(t, b, hung.ID).Status == job.StatusDead })
	enqueue(t, b, "ok")
	// ...yet later jobs still run, because the slot was reclaimed.
	eventually(t, "next job processed", func() bool { return healthy.Load() == 1 })

	if pool.Abandoned() != 1 {
		t.Fatalf("Abandoned() = %d, want 1", pool.Abandoned())
	}
	if got := status(t, b, hung.ID).LastError; !strings.Contains(got, "timed out") || !strings.Contains(got, "abandoned") {
		t.Fatalf("last_error = %q", got)
	}
}

func TestPool_ShutdownRequeuesHandlerThatIgnoresCancellation(t *testing.T) {
	b := newBroker(t, queue.Options{})
	started, release := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(release) })
	h := HandlerFunc(func(context.Context, *job.Job) error {
		close(started)
		<-release
		return nil
	})
	j := enqueue(t, b, "stuck")
	_, stop := startPoolP(t, b, h, Config{
		Concurrency:      1,
		ShutdownTimeout:  50 * time.Millisecond,
		HardTimeoutGrace: 50 * time.Millisecond,
	})
	<-started
	if err := stop(); !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("Run = %v", err)
	}
	// Requeued right away instead of waiting for its lease to expire.
	if got := status(t, b, j.ID); got.Status != job.StatusPending || got.RetryCount != 0 {
		t.Fatalf("got %+v", got)
	}
}

// ---- worker registry heartbeat --------------------------------------------------

func TestPool_PublishesHeartbeatAndDeregisters(t *testing.T) {
	b := newBroker(t, queue.Options{})
	ctx := context.Background()
	release := make(chan struct{})
	var started atomic.Int64
	h := HandlerFunc(func(_ context.Context, j *job.Job) error {
		if j.Type == "slow" {
			started.Add(1)
			<-release
			return nil
		}
		if j.Type == "bad" {
			return Permanent(errors.New("nope"))
		}
		return nil
	})
	for range 3 {
		enqueue(t, b, "fast")
	}
	enqueue(t, b, "bad")

	pool, stop := startPoolP(t, b, h, Config{
		WorkerID:         "test-worker-1",
		Queues:           []string{"critical", "default"},
		Concurrency:      2,
		RegistryInterval: 20 * time.Millisecond,
		ShutdownTimeout:  5 * time.Second,
	})
	if pool.ID() != "test-worker-1" {
		t.Fatalf("ID() = %q", pool.ID())
	}

	var w queue.WorkerInfo
	eventually(t, "heartbeat with processed=4 failed=1", func() bool {
		ws, _ := b.ListWorkers(ctx)
		if len(ws) != 1 {
			return false
		}
		w = ws[0]
		return w.Processed == 4 && w.Failed == 1
	})
	host, _ := os.Hostname()
	if w.ID != "test-worker-1" || w.State != queue.WorkerRunning || w.Hostname != host ||
		w.PID != os.Getpid() || w.Concurrency != 2 || fmt.Sprint(w.Queues) != "[critical default]" ||
		w.StartedAt.IsZero() || w.LastSeen.Before(w.StartedAt) {
		t.Fatalf("record = %+v", w)
	}

	// While a job is in flight, a shutdown shows the worker as draining.
	enqueue(t, b, "slow")
	eventually(t, "slow job started", func() bool { return started.Load() == 1 })
	eventually(t, "in_flight reported", func() bool {
		ws, _ := b.ListWorkers(ctx)
		return len(ws) == 1 && ws[0].InFlight == 1
	})
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	eventually(t, "draining state published", func() bool {
		ws, _ := b.ListWorkers(ctx)
		return len(ws) == 1 && ws[0].State == queue.WorkerDraining
	})

	close(release)
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if ws, _ := b.ListWorkers(ctx); len(ws) != 0 {
		t.Fatalf("worker still registered after clean shutdown: %+v", ws)
	}
}

func TestPool_DefaultWorkerIDIsUniquePerPool(t *testing.T) {
	b := newBroker(t, queue.Options{})
	a := NewPool(b, NewMux(), Config{Logger: quiet})
	c := NewPool(b, NewMux(), Config{Logger: quiet})
	host, _ := os.Hostname()
	if a.ID() == c.ID() || !strings.HasPrefix(a.ID(), host+"-") {
		t.Fatalf("ids %q, %q", a.ID(), c.ID())
	}
}
