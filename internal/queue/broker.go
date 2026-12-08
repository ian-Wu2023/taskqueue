// Package queue defines the storage-agnostic Broker contract. The Redis
// implementation lives alongside it (redis.go) and is selected at wiring
// time in cmd/, so workers, the API and tests depend only on these
// interfaces.
//
// Delivery semantics: at-least-once. A dequeued job is *leased* for a
// visibility timeout; if the worker neither Acks nor Nacks before the lease
// expires (crash, OOM, network partition), RequeueExpired returns it to its
// ready queue. Handlers must therefore be idempotent.
package queue

import (
	"context"
	"errors"
	"time"

	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// Sentinel errors returned by Broker implementations.
var (
	// ErrNoJob is returned by Dequeue when the wait timeout elapses with no
	// job available. It is a normal condition, not a failure.
	ErrNoJob = errors.New("queue: no job available")
	// ErrNotFound is returned when a job ID does not exist.
	ErrNotFound = errors.New("queue: job not found")
	// ErrLeaseLost is returned by Ack/Nack when the caller no longer holds
	// the job's lease (it expired and was requeued to another worker).
	ErrLeaseLost = errors.New("queue: lease lost")
	// ErrDuplicate is returned by the Enqueue methods when the ID already exists.
	ErrDuplicate = errors.New("queue: duplicate job id")
)

// Producer submits work.
type Producer interface {
	// Enqueue makes j immediately available on j.Queue. If j.ScheduledAt is
	// in the future it is treated as EnqueueAt(ctx, j, j.ScheduledAt).
	Enqueue(ctx context.Context, j *job.Job) error
	// EnqueueAt stores j in the queue's scheduled set, scored by `at`; the
	// scheduler poller moves it to the ready queue once due. A time at or
	// before now enqueues immediately.
	EnqueueAt(ctx context.Context, j *job.Job, at time.Time) error
	// EnqueueIn is EnqueueAt(ctx, j, now+delay).
	EnqueueIn(ctx context.Context, j *job.Job, delay time.Duration) error
}

// Consumer is the worker-side half of the contract.
type Consumer interface {
	// Dequeue blocks for up to wait for a job on any of queues (checked in
	// order, giving earlier queues priority). The returned job is leased to
	// the caller for the broker's visibility timeout and is in StatusActive.
	// Returns ErrNoJob if nothing arrives in time.
	Dequeue(ctx context.Context, wait time.Duration, queues ...string) (*job.Job, error)

	// Ack marks a leased job as completed and releases its lease.
	Ack(ctx context.Context, j *job.Job) error

	// Nack records a failed attempt. If RetryCount < MaxRetries it
	// increments RetryCount, stores cause in LastError and puts the job in
	// the scheduled set to run again after retryIn (StatusRetrying).
	// Otherwise it dead-letters the job, preserving LastError and stamping
	// FailedAt. The decision and the move are one atomic step. j is updated
	// in place to reflect the resulting state.
	Nack(ctx context.Context, j *job.Job, cause error, retryIn time.Duration) error

	// MoveToDLQ dead-letters a job immediately, bypassing remaining
	// retries (used for permanent errors such as an undecodable payload).
	MoveToDLQ(ctx context.Context, j *job.Job, cause error) error

	// Requeue returns a leased job to the front of its queue without
	// counting an attempt. Used when a worker shuts down mid-job.
	Requeue(ctx context.Context, j *job.Job) error

	// ExtendLease pushes back the visibility deadline of a long-running job
	// (heartbeat). Returns ErrLeaseLost if the lease already expired.
	ExtendLease(ctx context.Context, j *job.Job, by time.Duration) error
}

// Maintainer performs the periodic housekeeping that moves time-based
// state forward. It is driven by internal/scheduler; implementations must be
// safe to run concurrently from multiple processes.
type Maintainer interface {
	// PromoteDue moves up to limit scheduled/retrying jobs whose run time is
	// <= now onto their ready queues. Returns the number moved.
	PromoteDue(ctx context.Context, now time.Time, limit int) (int, error)
	// RequeueExpired returns up to limit jobs whose lease expired before now
	// to their ready queues. Returns the number moved.
	RequeueExpired(ctx context.Context, now time.Time, limit int) (int, error)
}

// Stats is a point-in-time snapshot of a single queue.
type Stats struct {
	Queue     string `json:"queue"`
	Pending   int64  `json:"pending"`
	Active    int64  `json:"active"`
	Scheduled int64  `json:"scheduled"` // includes retrying jobs
	Dead      int64  `json:"dead"`
}

// Inspector provides the read and admin operations used by the HTTP API.
type Inspector interface {
	Get(ctx context.Context, id string) (*job.Job, error)
	Stats(ctx context.Context, queue string) (Stats, error)
	// ListDead pages through the dead-letter queue, newest first.
	ListDead(ctx context.Context, queue string, offset, limit int) ([]*job.Job, error)
	// RetryDead moves a dead job back to pending with RetryCount reset.
	RetryDead(ctx context.Context, id string) error
	// Queues lists every queue that has ever received a job, sorted.
	Queues(ctx context.Context) ([]string, error)
}

// Worker states reported in WorkerInfo.State.
const (
	WorkerRunning  = "running"  // fetching and processing jobs
	WorkerDraining = "draining" // shutdown signalled; finishing in-flight jobs
)

// WorkerInfo is the liveness record a worker process publishes.
type WorkerInfo struct {
	ID          string    `json:"id"`
	Hostname    string    `json:"hostname"`
	PID         int       `json:"pid"`
	Queues      []string  `json:"queues"`
	Concurrency int       `json:"concurrency"`
	State       string    `json:"state"`
	InFlight    int       `json:"in_flight"` // jobs executing right now
	Processed   int64     `json:"processed"` // attempts finished (succeeded + failed)
	Failed      int64     `json:"failed"`    // attempts that returned an error
	StartedAt   time.Time `json:"started_at"`
	LastSeen    time.Time `json:"last_seen"`
}

// WorkerRegistry tracks live worker processes. Records expire on their own
// if a worker stops heartbeating (crash, OOM kill, network partition), so a
// listing never shows a dead node for longer than its TTL.
type WorkerRegistry interface {
	// RegisterWorker upserts info and (re)sets its time-to-live.
	RegisterWorker(ctx context.Context, info WorkerInfo, ttl time.Duration) error
	// DeregisterWorker removes a worker immediately (clean shutdown).
	DeregisterWorker(ctx context.Context, id string) error
	// ListWorkers returns live workers, sorted by ID.
	ListWorkers(ctx context.Context) ([]WorkerInfo, error)
}

// Broker is the full contract a backend must satisfy.
type Broker interface {
	Producer
	Consumer
	Maintainer
	Inspector
	WorkerRegistry
	// Ping verifies connectivity (used by health checks).
	Ping(ctx context.Context) error
	Close() error
}
