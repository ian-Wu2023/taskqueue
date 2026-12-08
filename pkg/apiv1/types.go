// Package apiv1 defines the JSON wire format of the taskqueue REST API. It
// is shared by the server (internal/api) and the Go client (pkg/client), so
// the two cannot drift apart.
package apiv1

import (
	"encoding/json"
	"time"

	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// Error is the body of every non-2xx response.
type Error struct {
	Error string `json:"error"`
}

// Health is the body of GET /health.
type Health struct {
	Status string `json:"status"` // "ok" or "unavailable"
	Redis  string `json:"redis"`  // "ok" or the connection error
}

// QueueStats are the depths of one queue.
type QueueStats struct {
	Queue      string `json:"queue"`
	Ready      int64  `json:"ready"`      // waiting for a worker
	Processing int64  `json:"processing"` // leased by a worker
	Scheduled  int64  `json:"scheduled"`  // delayed or waiting out a retry backoff
	Dead       int64  `json:"dead"`       // in the dead-letter queue
}

// WorkerSummary counts live workers.
type WorkerSummary struct {
	Active   int `json:"active"`   // all live workers
	Draining int `json:"draining"` // of which shutting down
}

// Stats is the body of GET /stats.
type Stats struct {
	Queues  []QueueStats  `json:"queues"`
	Totals  QueueStats    `json:"totals"` // Queue is empty
	Workers WorkerSummary `json:"workers"`
}

// Worker is one live worker process.
type Worker struct {
	ID          string    `json:"id"`
	Hostname    string    `json:"hostname"`
	PID         int       `json:"pid"`
	Queues      []string  `json:"queues"`
	Concurrency int       `json:"concurrency"`
	State       string    `json:"state"` // "running" or "draining"
	InFlight    int       `json:"in_flight"`
	Processed   int64     `json:"processed"`
	Failed      int64     `json:"failed"`
	StartedAt   time.Time `json:"started_at"`
	LastSeen    time.Time `json:"last_seen"`
}

// Workers is the body of GET /workers.
type Workers struct {
	Workers []Worker `json:"workers"`
}

// DeadJob is a dead-lettered job with its failure details.
type DeadJob struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Queue      string          `json:"queue"`
	Payload    json.RawMessage `json:"payload,omitempty"`
	Error      string          `json:"error"`
	FailedAt   time.Time       `json:"failed_at"`
	RetryCount int             `json:"retry_count"`
	MaxRetries int             `json:"max_retries"`
	CreatedAt  time.Time       `json:"created_at"`
}

// DLQ is the body of GET /dlq.
type DLQ struct {
	Queue  string    `json:"queue,omitempty"` // empty when listing all queues
	Offset int       `json:"offset"`
	Limit  int       `json:"limit"`
	Jobs   []DeadJob `json:"jobs"`
}

// RetryResult is the body of POST /dlq/{id}/retry.
type RetryResult struct {
	ID     string     `json:"id"`
	Status job.Status `json:"status"`
}

// EnqueueRequest is the body of POST /jobs. Only Type is required.
type EnqueueRequest struct {
	// ID makes the request idempotent: resubmitting the same ID returns 409.
	ID      string          `json:"id,omitempty"`
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload,omitempty"`
	Queue   string          `json:"queue,omitempty"`
	// MaxRetries defaults to job.DefaultMaxRetries when omitted.
	MaxRetries *int `json:"max_retries,omitempty"`
	// Delay ("30s", "5m") or RunAt (RFC 3339) schedule the job; not both.
	Delay string     `json:"delay,omitempty"`
	RunAt *time.Time `json:"run_at,omitempty"`
	// Timeout ("2m") caps each execution attempt.
	Timeout string `json:"timeout,omitempty"`
}

// Job is the body of POST /jobs (201) and GET /jobs/{id}.
type Job = job.Job
