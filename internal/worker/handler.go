// Package worker runs a pool of goroutines that pull jobs from a
// queue.Consumer and dispatch them to registered Handlers.
package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// Handler executes a single job. The context is cancelled when the job's
// timeout elapses or the worker is shutting down; handlers must honour it.
//
// Return values:
//   - nil                 → job is Acked.
//   - Permanent(err)      → job is dead-lettered without further retries.
//   - any other error     → job is Nacked and retried with backoff.
//
// Delivery is at-least-once, so handlers must be idempotent.
type Handler interface {
	Handle(ctx context.Context, j *job.Job) error
}

// HandlerFunc adapts an ordinary function to Handler.
type HandlerFunc func(ctx context.Context, j *job.Job) error

// Handle calls f(ctx, j).
func (f HandlerFunc) Handle(ctx context.Context, j *job.Job) error { return f(ctx, j) }

// Middleware wraps a Handler (logging, metrics, tracing, panic recovery).
type Middleware func(Handler) Handler

// permanentError marks a failure that retrying cannot fix.
type permanentError struct{ err error }

func (e *permanentError) Error() string { return "permanent: " + e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent wraps err so the worker dead-letters the job instead of retrying.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err (or anything it wraps) is permanent.
func IsPermanent(err error) bool {
	var pe *permanentError
	return errors.As(err, &pe)
}

// ErrNoHandler is returned (as a permanent error) for unknown job types.
var ErrNoHandler = errors.New("worker: no handler registered for job type")

var _ Handler = (*Mux)(nil)

// Mux routes jobs to Handlers by job.Type. It is itself a Handler, so it can
// be wrapped with Middleware. Safe for concurrent use.
type Mux struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewMux returns an empty Mux.
func NewMux() *Mux { return &Mux{handlers: make(map[string]Handler)} }

// Register registers h for jobType. It panics on duplicate registration,
// mirroring net/http.ServeMux, since that is always a programming error.
func (m *Mux) Register(jobType string, h Handler) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, dup := m.handlers[jobType]; dup {
		panic(fmt.Sprintf("worker: duplicate handler for job type %q", jobType))
	}
	m.handlers[jobType] = h
}

// RegisterFunc registers a function for jobType.
func (m *Mux) RegisterFunc(jobType string, f func(context.Context, *job.Job) error) {
	m.Register(jobType, HandlerFunc(f))
}

// Types returns the registered job types (used for logging/metrics).
func (m *Mux) Types() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.handlers))
	for t := range m.handlers {
		out = append(out, t)
	}
	return out
}

// Handle implements Handler by routing on j.Type.
func (m *Mux) Handle(ctx context.Context, j *job.Job) error {
	m.mu.RLock()
	h, ok := m.handlers[j.Type]
	m.mu.RUnlock()
	if !ok {
		return Permanent(fmt.Errorf("%w: %q", ErrNoHandler, j.Type))
	}
	return h.Handle(ctx, j) //nolint:wrapcheck // transparent router; callers inspect the handler's own error
}

// Chain applies middleware so that the first one listed is the outermost.
func Chain(h Handler, mw ...Middleware) Handler {
	for i := len(mw) - 1; i >= 0; i-- {
		h = mw[i](h)
	}
	return h
}
