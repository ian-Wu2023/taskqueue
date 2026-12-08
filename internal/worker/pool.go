package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/internal/scheduler"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// Config tunes a Pool. Zero values select the defaults.
type Config struct {
	// Queues to consume, highest priority first (default ["default"]).
	Queues []string
	// Concurrency is the maximum number of jobs processed at once
	// (default runtime.NumCPU()).
	Concurrency int
	// ShutdownTimeout is how long Run waits for in-flight jobs after its
	// context is cancelled before aborting them (default 30s).
	ShutdownTimeout time.Duration

	// JobTimeout is the default per-execution limit, applied with
	// context.WithTimeout; a job's own Timeout field overrides it.
	// Default 10m; negative disables the default (jobs without their own
	// Timeout may then run forever).
	JobTimeout time.Duration
	// HardTimeoutGrace is how long a handler may keep running after its
	// context is done (timeout, shutdown abort or lost lease) before the
	// pool stops waiting: the job is recorded as failed and the worker slot
	// freed, so a handler that ignores cancellation cannot hold a slot
	// forever. Its goroutine cannot be killed and is leaked until it
	// returns; Abandoned() counts these. Default 5s.
	HardTimeoutGrace time.Duration

	// SchedulerInterval is how often the built-in poller moves due delayed
	// and retrying jobs to the ready queue, and recovers expired leases.
	// It runs only if the consumer also implements queue.Maintainer.
	// Default 1s; negative disables it (run internal/scheduler yourself).
	SchedulerInterval time.Duration

	// WorkerID identifies this process in the worker registry
	// (default "<hostname>-<pid>-<random>").
	WorkerID string
	// RegistryInterval is how often the worker publishes its liveness record
	// (state, in-flight and processed counts, host metadata). The record
	// expires after 3 intervals without a heartbeat. Only used if the
	// consumer implements queue.WorkerRegistry. Default 5s; negative disables.
	RegistryInterval time.Duration

	// DequeueWait is how long one Dequeue call blocks (default 1s). It only
	// affects how often the fetch loop wakes up when idle.
	DequeueWait time.Duration
	// HeartbeatInterval is how often a running job's lease is extended
	// (default 10s). Keep it well below the broker's VisibilityTimeout.
	HeartbeatInterval time.Duration
	// LeaseExtension is how far each heartbeat pushes the lease (default 30s).
	LeaseExtension time.Duration
	// RetryPolicy computes the delay before a failed job runs again
	// (default DefaultRetryPolicy: exponential with jitter).
	RetryPolicy RetryPolicy
	// Logger (default slog.Default()).
	Logger *slog.Logger
}

// DefaultJobTimeout is used when Config.JobTimeout is zero.
const DefaultJobTimeout = 10 * time.Minute

func (c *Config) setDefaults() {
	if len(c.Queues) == 0 {
		c.Queues = []string{job.DefaultQueue}
	}
	if c.Concurrency <= 0 {
		c.Concurrency = runtime.NumCPU()
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = 30 * time.Second
	}
	if c.JobTimeout == 0 {
		c.JobTimeout = DefaultJobTimeout
	}
	if c.HardTimeoutGrace <= 0 {
		c.HardTimeoutGrace = 5 * time.Second
	}
	if c.SchedulerInterval == 0 {
		c.SchedulerInterval = time.Second
	}
	if c.DequeueWait <= 0 {
		c.DequeueWait = time.Second
	}
	if c.WorkerID == "" {
		c.WorkerID = defaultWorkerID()
	}
	if c.RegistryInterval == 0 {
		c.RegistryInterval = 5 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 10 * time.Second
	}
	if c.LeaseExtension <= 0 {
		c.LeaseExtension = 30 * time.Second
	}
	if c.RetryPolicy == nil {
		c.RetryPolicy = DefaultRetryPolicy
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// ErrShutdownTimeout is returned by Run when in-flight jobs did not finish
// within ShutdownTimeout. Those jobs were requeued without losing a retry.
var ErrShutdownTimeout = errors.New("worker: shutdown timeout exceeded")

// ErrJobTimeout marks a job that exceeded its execution timeout. It is
// retryable: the error recorded in LastError wraps it.
var ErrJobTimeout = errors.New("job timed out")

// errAbandoned marks a handler that ignored cancellation past HardTimeoutGrace.
var errAbandoned = errors.New("handler ignored cancellation and was abandoned")

// brokerOpTimeout bounds each Ack/Nack/Requeue. Those calls use a context
// detached from shutdown so a job that finished is still recorded as such.
const brokerOpTimeout = 5 * time.Second

// Pool pulls jobs from a queue.Consumer and runs them on a bounded number of
// goroutines.
//
// Architecture: one fetch loop acquires a slot from a semaphore channel
// *before* dequeuing, so the pool never leases a job it cannot start right
// away (a leased job sitting in a buffer would burn its visibility timeout).
// Each job runs in its own goroutine, which releases its slot when done.
// A scheduler goroutine promotes due delayed/retry jobs alongside.
type Pool struct {
	consumer queue.Consumer
	handler  Handler
	cfg      Config
	log      *slog.Logger

	inFlight  atomic.Int64
	abandoned atomic.Int64
	processed atomic.Int64
	failed    atomic.Int64
	draining  atomic.Bool
	drainCh   chan struct{} // closed when Run starts draining
	startedAt time.Time
}

// NewPool creates a Pool. The handler is typically a *Mux wrapped with
// middleware via Chain.
func NewPool(c queue.Consumer, h Handler, cfg Config) *Pool {
	cfg.setDefaults()
	return &Pool{consumer: c, handler: h, cfg: cfg, log: cfg.Logger}
}

// InFlight reports the number of jobs currently occupying a worker slot.
func (p *Pool) InFlight() int { return int(p.inFlight.Load()) }

// ID returns the worker ID published to the registry.
func (p *Pool) ID() string { return p.cfg.WorkerID }

// Processed reports how many job attempts finished (succeeded or failed).
func (p *Pool) Processed() int64 { return p.processed.Load() }

// Failed reports how many job attempts returned an error.
func (p *Pool) Failed() int64 { return p.failed.Load() }

// Abandoned reports how many handler goroutines were given up on after
// ignoring cancellation (see Config.HardTimeoutGrace).
func (p *Pool) Abandoned() int { return int(p.abandoned.Load()) }

// Run processes jobs until ctx is cancelled, then shuts down gracefully:
//
//  1. Stop fetching: no new jobs are leased; the scheduler poller stops.
//  2. Wait up to ShutdownTimeout for in-flight jobs to finish and be acked.
//  3. If any are still running, cancel their contexts and requeue their
//     jobs without losing a retry.
//
// It returns nil after a clean shutdown and ErrShutdownTimeout otherwise.
func (p *Pool) Run(ctx context.Context) error {
	// jobsCtx outlives ctx on purpose: a shutdown signal must not interrupt
	// running handlers; only the shutdown timeout does.
	jobsCtx, abort := context.WithCancel(context.WithoutCancel(ctx))
	defer abort()

	p.startedAt = time.Now().UTC()
	p.drainCh = make(chan struct{})
	var bg sync.WaitGroup
	defer bg.Wait()

	// The registry heartbeat outlives ctx: a draining worker stays visible
	// (as "draining") until Run returns, then deregisters.
	if r, ok := p.consumer.(queue.WorkerRegistry); ok && p.cfg.RegistryInterval > 0 {
		stopRegistry := make(chan struct{})
		defer close(stopRegistry) // runs before bg.Wait (LIFO)
		bg.Add(1)
		go func() {
			defer bg.Done()
			// Detached: the record must keep updating while draining.
			p.registryLoop(context.WithoutCancel(ctx), r, stopRegistry)
		}()
	}

	if m, ok := p.consumer.(queue.Maintainer); ok && p.cfg.SchedulerInterval > 0 {
		s := scheduler.New(m, scheduler.Config{Interval: p.cfg.SchedulerInterval, Logger: p.log})
		bg.Add(1)
		go func() {
			defer bg.Done()
			_ = s.Run(ctx)
		}()
	}

	sem := make(chan struct{}, p.cfg.Concurrency)
	var wg sync.WaitGroup

	p.log.Info("worker pool started",
		"concurrency", p.cfg.Concurrency, "queues", p.cfg.Queues)
	p.fetchLoop(ctx, jobsCtx, sem, &wg)
	p.draining.Store(true)
	close(p.drainCh)

	p.log.Info("worker pool draining", "in_flight", p.InFlight(), "timeout", p.cfg.ShutdownTimeout)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(p.cfg.ShutdownTimeout)
	defer timer.Stop()
	select {
	case <-done:
		p.log.Info("worker pool stopped cleanly")
		return nil
	case <-timer.C:
	}

	p.log.Warn("shutdown timeout exceeded; cancelling in-flight jobs", "in_flight", p.InFlight())
	abort()
	// process() stops waiting for a handler HardTimeoutGrace after its
	// context ends and then requeues the job, so this always completes.
	<-done
	return ErrShutdownTimeout
}

func (p *Pool) fetchLoop(ctx, jobsCtx context.Context, sem chan struct{}, wg *sync.WaitGroup) {
	var backoff time.Duration
	for {
		// Wait for a free slot (or shutdown).
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}

		j, err := p.consumer.Dequeue(ctx, p.cfg.DequeueWait, p.cfg.Queues...)
		if err != nil {
			<-sem
			switch {
			case ctx.Err() != nil:
				return
			case errors.Is(err, queue.ErrNoJob):
				backoff = 0
				continue
			}
			// Broker unavailable: back off so we don't hammer it.
			backoff = min(max(2*backoff, 100*time.Millisecond), 5*time.Second)
			p.log.Error("dequeue failed", "err", err, "retry_in", backoff)
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return
			}
			continue
		}
		backoff = 0

		wg.Add(1)
		p.inFlight.Add(1)
		go func() {
			defer func() {
				p.inFlight.Add(-1)
				<-sem
				wg.Done()
			}()
			p.process(jobsCtx, j)
		}()
	}
}

// timeoutFor resolves the execution limit: the job's own Timeout, else the
// pool default. Zero means no limit.
func (p *Pool) timeoutFor(j *job.Job) time.Duration {
	if j.Timeout > 0 {
		return j.Timeout
	}
	return max(p.cfg.JobTimeout, 0)
}

// process runs one job and records the outcome with the broker.
func (p *Pool) process(jobsCtx context.Context, j *job.Job) {
	log := p.log.With("job_id", j.ID, "type", j.Type, "queue", j.Queue, "attempt", j.RetryCount+1)

	ctx, cancel := context.WithCancel(jobsCtx)
	defer cancel()
	timeout := p.timeoutFor(j)
	if timeout > 0 {
		var cancelTimeout context.CancelFunc
		ctx, cancelTimeout = context.WithTimeout(ctx, timeout)
		defer cancelTimeout()
	}

	var leaseLost atomic.Bool
	stopHeartbeat := p.heartbeat(ctx, j, func() {
		leaseLost.Store(true)
		cancel()
	}, log)

	start := time.Now()
	err := p.execute(ctx, j)
	stopHeartbeat()
	if errors.Is(err, errAbandoned) {
		p.abandoned.Add(1)
	}
	// Attribute a deadline to the job's timeout (not to shutdown or a lost
	// lease) so LastError says what actually happened.
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) && jobsCtx.Err() == nil && !leaseLost.Load() {
		err = fmt.Errorf("%w after %s: %w", ErrJobTimeout, timeout, err)
	}
	log = log.With("duration", time.Since(start))

	// Broker writes must succeed even mid-shutdown.
	bctx, bcancel := context.WithTimeout(context.WithoutCancel(jobsCtx), brokerOpTimeout)
	defer bcancel()

	var opErr error
	switch {
	case leaseLost.Load():
		// Another worker owns this job now; touching it would corrupt its state.
		log.Warn("lease lost while running; abandoning result", "err", err)
		return
	case err == nil:
		p.processed.Add(1)
		opErr = p.consumer.Ack(bctx, j)
		log.Info("job completed")
	case jobsCtx.Err() != nil:
		// Aborted by shutdown timeout: not the job's fault, keep its retry budget.
		opErr = p.consumer.Requeue(bctx, j)
		log.Warn("job aborted by shutdown; requeued", "err", err)
	case IsPermanent(err):
		p.processed.Add(1)
		p.failed.Add(1)
		opErr = p.consumer.MoveToDLQ(bctx, j, err)
		log.Error("job failed permanently; dead-lettered", "err", err)
	default:
		// delay = base * 2^RetryCount + jitter. The broker decides atomically
		// whether a retry is still allowed; if not, it dead-letters instead
		// and the delay is unused.
		p.processed.Add(1)
		p.failed.Add(1)
		delay := p.cfg.RetryPolicy.Backoff(j.RetryCount)
		opErr = p.consumer.Nack(bctx, j, err, delay)
		switch {
		case opErr != nil:
		case j.Status == job.StatusDead:
			log.Error("job failed; retries exhausted, dead-lettered", "err", err, "retries", j.RetryCount)
		default:
			log.Warn("job failed; retry scheduled", "err", err,
				"retry_in", delay, "retry_at", j.ScheduledAt, "retry", j.RetryCount, "max_retries", j.MaxRetries)
		}
	}
	if opErr != nil {
		if errors.Is(opErr, queue.ErrLeaseLost) {
			log.Warn("lease expired before result was recorded; job will be redelivered", "err", opErr)
		} else {
			log.Error("failed to record job result", "err", opErr)
		}
	}
}

// execute runs the handler in its own goroutine so the pool can enforce a
// hard deadline: once ctx is done the handler gets HardTimeoutGrace to
// return before it is abandoned. Panics become retryable errors so one bad
// job cannot crash the process.
func (p *Pool) execute(ctx context.Context, j *job.Job) error {
	result := make(chan error, 1) // buffered: an abandoned handler can still send and exit
	go func() {
		defer func() {
			if r := recover(); r != nil {
				result <- fmt.Errorf("handler panic: %v\n%s", r, debug.Stack())
			}
		}()
		result <- p.handler.Handle(ctx, j)
	}()

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
	}
	grace := time.NewTimer(p.cfg.HardTimeoutGrace)
	defer grace.Stop()
	select {
	case err := <-result:
		return err
	case <-grace.C:
		p.log.Error("handler did not return after cancellation; abandoning its goroutine",
			"job_id", j.ID, "type", j.Type, "grace", p.cfg.HardTimeoutGrace)
		return fmt.Errorf("%w (%w)", errAbandoned, context.Cause(ctx))
	}
}

// heartbeat periodically extends j's lease until the returned stop function
// is called. If the lease is lost, onLost is invoked once.
func (p *Pool) heartbeat(ctx context.Context, j *job.Job, onLost func(), log *slog.Logger) (stop func()) {
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		t := time.NewTicker(p.cfg.HeartbeatInterval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), brokerOpTimeout)
				err := p.consumer.ExtendLease(bctx, j, p.cfg.LeaseExtension)
				cancel()
				switch {
				case errors.Is(err, queue.ErrLeaseLost):
					onLost()
					return
				case err != nil:
					// Transient: the next tick retries. The lease has slack.
					log.Warn("lease heartbeat failed", "err", err)
				}
			}
		}
	}()
	return func() {
		close(done)
		<-finished
	}
}

// registryLoop publishes this worker's liveness record every
// RegistryInterval until stop is closed, then deregisters it.
func (p *Pool) registryLoop(ctx context.Context, r queue.WorkerRegistry, stop <-chan struct{}) {
	ttl := 3 * p.cfg.RegistryInterval
	hostname, _ := os.Hostname()
	publish := func() {
		state := queue.WorkerRunning
		if p.draining.Load() {
			state = queue.WorkerDraining
		}
		opCtx, cancel := context.WithTimeout(ctx, brokerOpTimeout)
		defer cancel()
		err := r.RegisterWorker(opCtx, queue.WorkerInfo{
			ID:          p.cfg.WorkerID,
			Hostname:    hostname,
			PID:         os.Getpid(),
			Queues:      p.cfg.Queues,
			Concurrency: p.cfg.Concurrency,
			State:       state,
			InFlight:    p.InFlight(),
			Processed:   p.Processed(),
			Failed:      p.Failed(),
			StartedAt:   p.startedAt,
		}, ttl)
		if err != nil {
			p.log.Warn("worker heartbeat failed", "err", err)
		}
	}

	publish()
	t := time.NewTicker(p.cfg.RegistryInterval)
	defer t.Stop()
	drain := p.drainCh
	for {
		select {
		case <-drain: // publish the state change now, not on the next tick
			drain = nil
			publish()
		case <-stop:
			opCtx, cancel := context.WithTimeout(ctx, brokerOpTimeout)
			if err := r.DeregisterWorker(opCtx, p.cfg.WorkerID); err != nil {
				p.log.Warn("worker deregistration failed; record will expire", "err", err, "ttl", ttl)
			}
			cancel()
			return
		case <-t.C:
			publish()
		}
	}
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "worker"
	}
	var b [3]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}
