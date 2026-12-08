// Package job defines the core Job model shared by the server, workers and
// the public client. It is deliberately free of any Redis or transport
// concerns so it can be imported by external producers.
package job

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Status is the lifecycle state of a Job.
//
//	          Enqueue                Dequeue            Ack
//	(new) ───────────► pending ─────────────► active ───────► completed
//	  │                   ▲                     │
//	  │ EnqueueAt/In      │ PromoteDue          │ Nack (retries left)
//	  ▼                   │                     ▼
//	scheduled ────────────┘◄──────────────── retrying
//	                                            │
//	              Nack (exhausted) / MoveToDLQ  ▼
//	                                           dead
type Status string

const (
	StatusPending   Status = "pending"   // in a ready queue, waiting for a worker
	StatusScheduled Status = "scheduled" // waiting for ScheduledAt (delayed job)
	StatusActive    Status = "active"    // leased by a worker
	StatusRetrying  Status = "retrying"  // failed, waiting for its backoff to elapse
	StatusCompleted Status = "completed" // handler succeeded and the job was acked
	StatusDead      Status = "dead"      // retries exhausted or permanent failure; in the DLQ
)

// IsTerminal reports whether no further transitions are possible.
func (s Status) IsTerminal() bool { return s == StatusCompleted || s == StatusDead }

// DefaultQueue is used when a Job is enqueued without an explicit queue.
const DefaultQueue = "default"

// DefaultMaxRetries is applied when MaxRetries is left at zero by New.
const DefaultMaxRetries = 3

// Job is a unit of work. Payload is opaque to the queue; only the Handler
// registered for Type interprets it.
type Job struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload,omitempty"`
	Status      Status          `json:"status"`
	MaxRetries  int             `json:"max_retries"`
	RetryCount  int             `json:"retry_count"`
	ScheduledAt time.Time       `json:"scheduled_at,omitzero"` // zero = run immediately
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	LastError   string          `json:"last_error,omitempty"`
	// FailedAt is when the job was dead-lettered (zero unless Status is dead).
	FailedAt time.Time `json:"failed_at,omitzero"`
	// Timeout caps a single execution; zero uses the worker pool's default.
	Timeout time.Duration `json:"timeout,omitempty"`

	// LeaseID is set by the broker on Dequeue and identifies this particular
	// delivery. Ack/Nack verify it, so a worker whose lease expired (and whose
	// job was redelivered elsewhere) cannot complete someone else's attempt.
	LeaseID string `json:"-"`
}

// Option customises a Job built by New.
type Option func(*Job)

// WithQueue routes the job to a named queue.
func WithQueue(q string) Option { return func(j *Job) { j.Queue = q } }

// WithMaxRetries overrides DefaultMaxRetries. Zero means "never retry".
func WithMaxRetries(n int) Option { return func(j *Job) { j.MaxRetries = n } }

// WithTimeout limits each execution attempt of the job to d.
func WithTimeout(d time.Duration) Option { return func(j *Job) { j.Timeout = d } }

// WithRunAt delays execution until t.
func WithRunAt(t time.Time) Option { return func(j *Job) { j.ScheduledAt = t.UTC() } }

// WithDelay delays execution by d from now.
func WithDelay(d time.Duration) Option {
	return func(j *Job) { j.ScheduledAt = time.Now().UTC().Add(d) }
}

// New builds a validated Job, marshalling payload to JSON.
func New(jobType string, payload any, opts ...Option) (*Job, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("job: marshal payload: %w", err)
	}
	now := time.Now().UTC()
	j := &Job{
		ID:         uuid.NewString(),
		Type:       jobType,
		Queue:      DefaultQueue,
		Payload:    raw,
		Status:     StatusPending,
		MaxRetries: DefaultMaxRetries,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	for _, opt := range opts {
		opt(j)
	}
	if j.ScheduledAt.After(now) {
		j.Status = StatusScheduled
	}
	if err := j.Validate(); err != nil {
		return nil, err
	}
	return j, nil
}

// Validation errors.
var (
	ErrMissingID   = errors.New("job: id is required")
	ErrMissingType = errors.New("job: type is required")
	ErrMissingQ    = errors.New("job: queue is required")
	ErrBadRetries  = errors.New("job: max_retries must be >= 0")
	ErrBadTimeout  = errors.New("job: timeout must be >= 0")
)

// Validate checks invariants that every Job must satisfy before it is
// handed to a Broker.
func (j *Job) Validate() error {
	switch {
	case j.ID == "":
		return ErrMissingID
	case j.Type == "":
		return ErrMissingType
	case j.Queue == "":
		return ErrMissingQ
	case j.MaxRetries < 0:
		return ErrBadRetries
	case j.Timeout < 0:
		return ErrBadTimeout
	}
	return nil
}

// CanRetry reports whether another attempt is allowed after a failure.
func (j *Job) CanRetry() bool { return j.RetryCount < j.MaxRetries }

// Decode unmarshals the payload into v.
func (j *Job) Decode(v any) error {
	if err := json.Unmarshal(j.Payload, v); err != nil {
		return fmt.Errorf("job %s: decode payload: %w", j.ID, err)
	}
	return nil
}
