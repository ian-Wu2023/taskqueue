// Package api is the operator-facing REST API: health, queue statistics,
// worker liveness, dead-letter queue management and job submission.
//
// It is built on the standard library only (Go 1.22+ method/path patterns).
//
//	GET  /health            liveness + Redis connectivity (never needs auth)
//	GET  /stats             queue depths + live worker count
//	GET  /workers           live worker records
//	GET  /dlq               dead-lettered jobs, newest first (?queue=&offset=&limit=)
//	POST /dlq/{id}/retry    move a dead job back to its ready queue
//	POST /jobs              enqueue a job
//	GET  /jobs/{id}         fetch a job
package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/pkg/apiv1"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// Backend is the subset of queue.Broker the API needs.
type Backend interface {
	Ping(ctx context.Context) error
	Enqueue(ctx context.Context, j *job.Job) error
	Get(ctx context.Context, id string) (*job.Job, error)
	Stats(ctx context.Context, queue string) (queue.Stats, error)
	Queues(ctx context.Context) ([]string, error)
	ListDead(ctx context.Context, queue string, offset, limit int) ([]*job.Job, error)
	RetryDead(ctx context.Context, id string) error
	ListWorkers(ctx context.Context) ([]queue.WorkerInfo, error)
}

var _ Backend = (queue.Broker)(nil)

// Config tunes the API server.
type Config struct {
	// Token, if set, is required as "Authorization: Bearer <token>" on every
	// endpoint except /health. Leave empty only on trusted networks: the API
	// can enqueue jobs and resurrect dead ones.
	Token string
	// MaxBodyBytes caps request bodies (default 1 MiB).
	MaxBodyBytes int64
	// Logger (default slog.Default()).
	Logger *slog.Logger
}

// DLQ page size limits.
const (
	DefaultDLQLimit = 50
	MaxDLQLimit     = 500
)

// Server implements http.Handler.
type Server struct {
	b   Backend
	cfg Config
	log *slog.Logger
	h   http.Handler
}

// New returns the API handler.
func New(b Backend, cfg Config) *Server {
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 1 << 20
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	s := &Server{b: b, cfg: cfg, log: cfg.Logger}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.health)
	mux.HandleFunc("GET /stats", s.stats)
	mux.HandleFunc("GET /workers", s.workers)
	mux.HandleFunc("GET /dlq", s.listDLQ)
	mux.HandleFunc("POST /dlq/{id}/retry", s.retryDLQ)
	mux.HandleFunc("POST /jobs", s.enqueue)
	mux.HandleFunc("GET /jobs/{id}", s.getJob)

	s.h = s.recoverer(s.logger(s.auth(jsonFallback(mux))))
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.h.ServeHTTP(w, r) }

// ---- responses -----------------------------------------------------------------

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, apiv1.Error{Error: msg})
}

// fail maps broker errors to HTTP statuses. Unexpected errors are logged
// in full but reported generically, so internals don't leak to clients.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, queue.ErrNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, queue.ErrDuplicate):
		writeError(w, http.StatusConflict, err.Error())
	case isValidation(err):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, context.Canceled):
		// Client went away; nothing useful to send.
	default:
		s.log.Error("api: request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func isValidation(err error) bool {
	for _, v := range []error{job.ErrMissingID, job.ErrMissingType, job.ErrMissingQ, job.ErrBadRetries, job.ErrBadTimeout} {
		if errors.Is(err, v) {
			return true
		}
	}
	return false
}

// ---- middleware ----------------------------------------------------------------

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) logger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		level := slog.LevelInfo
		if r.URL.Path == "/health" {
			level = slog.LevelDebug // probes would drown everything else
		}
		s.log.Log(r.Context(), level, "api request", "method", r.Method, "path", r.URL.Path,
			"status", rec.status, "duration", time.Since(start))
	})
}

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler { //nolint:errorlint // sentinel compared by identity, as net/http does
					panic(v)
				}
				s.log.Error("api: panic", "panic", v, "stack", string(debug.Stack()))
				writeError(w, http.StatusInternalServerError, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// jsonFallback makes the mux's own 404/405 responses (no route matched)
// JSON like every other error, keeping the Allow header it sets for 405.
func jsonFallback(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, pattern := mux.Handler(r); pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		mux.ServeHTTP(&jsonErrorWriter{ResponseWriter: w}, r)
	})
}

// jsonErrorWriter replaces a plain-text error body with an apiv1.Error.
type jsonErrorWriter struct {
	http.ResponseWriter
	wrote bool
}

func (w *jsonErrorWriter) WriteHeader(code int) {
	w.Header().Del("X-Content-Type-Options")
	writeError(w.ResponseWriter, code, strings.ToLower(http.StatusText(code)))
	w.wrote = true
}

func (w *jsonErrorWriter) Write(b []byte) (int, error) {
	if w.wrote {
		return len(b), nil // discard the mux's text body
	}
	return w.ResponseWriter.Write(b) //nolint:wrapcheck // passthrough
}

func (s *Server) auth(next http.Handler) http.Handler {
	if s.cfg.Token == "" {
		return next
	}
	want := "Bearer " + s.cfg.Token
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" && !constantTimeEqual(r.Header.Get("Authorization"), want) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="taskqueue"`)
			writeError(w, http.StatusUnauthorized, "missing or invalid bearer token")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// decodeJSON reads a size-limited JSON body, rejecting unknown fields so
// typos ("max_retry") fail loudly instead of being silently ignored.
func (s *Server) decodeJSON(w http.ResponseWriter, r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, s.cfg.MaxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return fmt.Errorf("request body exceeds %d bytes", tooBig.Limit)
		}
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	if dec.More() {
		return errors.New("invalid JSON body: trailing data")
	}
	return nil
}
