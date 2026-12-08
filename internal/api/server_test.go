package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/pkg/apiv1"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type env struct {
	t   *testing.T
	mr  *miniredis.Miniredis
	b   *queue.RedisBroker
	srv *Server
	now time.Time
}

func newEnv(t *testing.T, cfg Config) *env {
	t.Helper()
	mr := miniredis.RunT(t)
	e := &env{t: t, mr: mr, now: time.Now().UTC()}
	e.b = queue.NewRedisBroker(redis.NewClient(&redis.Options{Addr: mr.Addr()}),
		queue.Options{Now: func() time.Time { return e.now }})
	t.Cleanup(func() { _ = e.b.Close() })
	cfg.Logger = quiet
	e.srv = New(e.b, cfg)
	return e
}

// do performs a request and decodes the JSON response into out (if non-nil).
func (e *env) do(method, path, body string, out any, hdr ...string) *httptest.ResponseRecorder {
	e.t.Helper()
	var rd io.Reader
	if body != "" {
		rd = strings.NewReader(body)
	}
	req := httptest.NewRequestWithContext(e.t.Context(), method, path, rd)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	rec := httptest.NewRecorder()
	e.srv.ServeHTTP(rec, req)
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		e.t.Fatalf("%s %s: Content-Type = %q", method, path, ct)
	}
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			e.t.Fatalf("%s %s: decode %q: %v", method, path, rec.Body.String(), err)
		}
	}
	return rec
}

func (e *env) mustStatus(rec *httptest.ResponseRecorder, want int) {
	e.t.Helper()
	if rec.Code != want {
		e.t.Fatalf("status = %d, want %d; body: %s", rec.Code, want, rec.Body.String())
	}
}

func (e *env) enqueue(typ string, opts ...job.Option) *job.Job {
	e.t.Helper()
	j, err := job.New(typ, map[string]int{"n": 1}, opts...)
	if err != nil {
		e.t.Fatal(err)
	}
	if err := e.b.Enqueue(context.Background(), j); err != nil {
		e.t.Fatal(err)
	}
	return j
}

// kill dead-letters a fresh job on q with the given error.
func (e *env) kill(q, typ, reason string) *job.Job {
	e.t.Helper()
	ctx := context.Background()
	e.enqueue(typ, job.WithQueue(q), job.WithMaxRetries(0))
	j, err := e.b.Dequeue(ctx, 0, q)
	if err != nil {
		e.t.Fatal(err)
	}
	if err := e.b.Nack(ctx, j, errors.New(reason), 0); err != nil {
		e.t.Fatal(err)
	}
	return j
}

// ---- /health ------------------------------------------------------------------

func TestHealth(t *testing.T) {
	e := newEnv(t, Config{})
	var h apiv1.Health
	e.mustStatus(e.do("GET", "/health", "", &h), http.StatusOK)
	if h.Status != "ok" || h.Redis != "ok" {
		t.Fatalf("got %+v", h)
	}

	e.mr.Close() // Redis goes away
	e.mustStatus(e.do("GET", "/health", "", &h), http.StatusServiceUnavailable)
	if h.Status != "unavailable" || h.Redis == "ok" {
		t.Fatalf("got %+v", h)
	}
}

// ---- /stats -------------------------------------------------------------------

func TestStats(t *testing.T) {
	e := newEnv(t, Config{})
	ctx := context.Background()

	e.enqueue("a")
	e.enqueue("a")
	e.enqueue("a")
	if _, err := e.b.Dequeue(ctx, 0); err != nil { // 1 processing, 2 ready
		t.Fatal(err)
	}
	e.enqueue("a", job.WithDelay(time.Hour)) // scheduled
	e.kill("emails", "email:send", "smtp 550")

	for _, w := range []queue.WorkerInfo{
		{ID: "w1", State: queue.WorkerRunning},
		{ID: "w2", State: queue.WorkerDraining},
	} {
		if err := e.b.RegisterWorker(ctx, w, time.Minute); err != nil {
			t.Fatal(err)
		}
	}

	var s apiv1.Stats
	e.mustStatus(e.do("GET", "/stats", "", &s), http.StatusOK)
	want := []apiv1.QueueStats{
		{Queue: "default", Ready: 2, Processing: 1, Scheduled: 1, Dead: 0},
		{Queue: "emails", Ready: 0, Processing: 0, Scheduled: 0, Dead: 1},
	}
	if len(s.Queues) != 2 || s.Queues[0] != want[0] || s.Queues[1] != want[1] {
		t.Fatalf("queues = %+v", s.Queues)
	}
	if s.Totals != (apiv1.QueueStats{Ready: 2, Processing: 1, Scheduled: 1, Dead: 1}) {
		t.Fatalf("totals = %+v", s.Totals)
	}
	if s.Workers != (apiv1.WorkerSummary{Active: 2, Draining: 1}) {
		t.Fatalf("workers = %+v", s.Workers)
	}
}

func TestStats_EmptySystemReturnsArraysNotNull(t *testing.T) {
	e := newEnv(t, Config{})
	rec := e.do("GET", "/stats", "", nil)
	e.mustStatus(rec, http.StatusOK)
	if !strings.Contains(rec.Body.String(), `"queues":[]`) {
		t.Fatalf("body = %s", rec.Body.String())
	}
}

func TestStats_ExpiredWorkersAreNotCounted(t *testing.T) {
	e := newEnv(t, Config{})
	_ = e.b.RegisterWorker(context.Background(), queue.WorkerInfo{ID: "gone"}, 10*time.Second)
	e.now = e.now.Add(11 * time.Second) // heartbeat missed
	var s apiv1.Stats
	e.do("GET", "/stats", "", &s)
	if s.Workers.Active != 0 {
		t.Fatalf("active = %d, want 0", s.Workers.Active)
	}
}

// ---- /workers -----------------------------------------------------------------

func TestWorkers(t *testing.T) {
	e := newEnv(t, Config{})
	info := queue.WorkerInfo{
		ID: "host-1-abc", Hostname: "host", PID: 42, Queues: []string{"critical", "default"},
		Concurrency: 8, State: queue.WorkerRunning, InFlight: 3, Processed: 120, Failed: 4,
		StartedAt: e.now.Add(-time.Hour),
	}
	_ = e.b.RegisterWorker(context.Background(), info, time.Minute)
	var ws apiv1.Workers
	e.mustStatus(e.do("GET", "/workers", "", &ws), http.StatusOK)
	if len(ws.Workers) != 1 {
		t.Fatalf("got %+v", ws)
	}
	w := ws.Workers[0]
	if w.ID != info.ID || w.PID != 42 || w.Processed != 120 || w.InFlight != 3 || w.LastSeen.IsZero() {
		t.Fatalf("got %+v", w)
	}
}

// ---- /dlq ---------------------------------------------------------------------

func TestListDLQ_AllQueuesNewestFirstWithReasons(t *testing.T) {
	e := newEnv(t, Config{})
	a := e.kill("default", "image:resize", "decoder: unsupported format")
	e.now = e.now.Add(time.Second)
	b := e.kill("emails", "email:send", "smtp 550: mailbox unavailable")
	e.now = e.now.Add(time.Second)
	c := e.kill("default", "image:resize", "timeout")

	var d apiv1.DLQ
	e.mustStatus(e.do("GET", "/dlq", "", &d), http.StatusOK)
	if len(d.Jobs) != 3 || d.Jobs[0].ID != c.ID || d.Jobs[1].ID != b.ID || d.Jobs[2].ID != a.ID {
		t.Fatalf("order = %+v", d.Jobs)
	}
	got := d.Jobs[1]
	if got.Error != "smtp 550: mailbox unavailable" || got.Queue != "emails" || got.Type != "email:send" ||
		got.FailedAt.IsZero() || string(got.Payload) != `{"n":1}` {
		t.Fatalf("dead job details = %+v", got)
	}
	if d.Limit != DefaultDLQLimit || d.Offset != 0 {
		t.Fatalf("paging = %d/%d", d.Offset, d.Limit)
	}

	// Pagination across the merged list.
	e.do("GET", "/dlq?offset=1&limit=1", "", &d)
	if len(d.Jobs) != 1 || d.Jobs[0].ID != b.ID {
		t.Fatalf("page = %+v", d.Jobs)
	}
	e.do("GET", "/dlq?offset=5", "", &d)
	if len(d.Jobs) != 0 {
		t.Fatalf("past the end = %+v", d.Jobs)
	}
	// Single-queue filter.
	e.do("GET", "/dlq?queue=emails", "", &d)
	if len(d.Jobs) != 1 || d.Jobs[0].ID != b.ID || d.Queue != "emails" {
		t.Fatalf("filtered = %+v", d)
	}
}

func TestListDLQ_BadParams(t *testing.T) {
	e := newEnv(t, Config{})
	for _, q := range []string{"limit=0", "limit=501", "limit=x", "offset=-1", "offset=x"} {
		var er apiv1.Error
		e.mustStatus(e.do("GET", "/dlq?"+q, "", &er), http.StatusBadRequest)
		if er.Error == "" {
			t.Fatalf("%s: empty error message", q)
		}
	}
}

func TestRetryDLQ(t *testing.T) {
	e := newEnv(t, Config{})
	dead := e.kill("default", "x", "boom")

	var r apiv1.RetryResult
	e.mustStatus(e.do("POST", "/dlq/"+dead.ID+"/retry", "", &r), http.StatusOK)
	if r.ID != dead.ID || r.Status != job.StatusPending {
		t.Fatalf("got %+v", r)
	}
	j, _ := e.b.Get(context.Background(), dead.ID)
	if j.Status != job.StatusPending || j.RetryCount != 0 {
		t.Fatalf("job after retry = %+v", j)
	}

	// Retrying again: no longer dead → 404. Unknown ID → 404.
	e.mustStatus(e.do("POST", "/dlq/"+dead.ID+"/retry", "", nil), http.StatusNotFound)
	e.mustStatus(e.do("POST", "/dlq/nope/retry", "", nil), http.StatusNotFound)
	// Wrong method.
	e.mustStatus(e.do("GET", "/dlq/"+dead.ID+"/retry", "", nil), http.StatusMethodNotAllowed)
}

// ---- /jobs --------------------------------------------------------------------

func TestEnqueue(t *testing.T) {
	e := newEnv(t, Config{})
	var j apiv1.Job
	rec := e.do("POST", "/jobs",
		`{"type":"email:send","payload":{"to":"a@b.c"},"queue":"emails","max_retries":5,"timeout":"2m"}`, &j)
	e.mustStatus(rec, http.StatusCreated)
	if loc := rec.Header().Get("Location"); loc != "/jobs/"+j.ID {
		t.Fatalf("Location = %q", loc)
	}
	stored, err := e.b.Get(context.Background(), j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Type != "email:send" || stored.Queue != "emails" || stored.MaxRetries != 5 ||
		stored.Timeout != 2*time.Minute || stored.Status != job.StatusPending || string(stored.Payload) != `{"to":"a@b.c"}` {
		t.Fatalf("stored %+v", stored)
	}
}

func TestEnqueue_Defaults(t *testing.T) {
	e := newEnv(t, Config{})
	var j apiv1.Job
	e.mustStatus(e.do("POST", "/jobs", `{"type":"x"}`, &j), http.StatusCreated)
	if j.Queue != job.DefaultQueue || j.MaxRetries != job.DefaultMaxRetries || string(j.Payload) != "{}" {
		t.Fatalf("got %+v", j)
	}
	// Explicit zero retries must be honoured, not replaced by the default.
	e.mustStatus(e.do("POST", "/jobs", `{"type":"x","max_retries":0}`, &j), http.StatusCreated)
	if j.MaxRetries != 0 {
		t.Fatalf("max_retries = %d, want 0", j.MaxRetries)
	}
}

func TestEnqueue_Scheduled(t *testing.T) {
	e := newEnv(t, Config{})
	var j apiv1.Job
	e.mustStatus(e.do("POST", "/jobs", `{"type":"x","delay":"10m"}`, &j), http.StatusCreated)
	if j.Status != job.StatusScheduled {
		t.Fatalf("delay: status = %s", j.Status)
	}
	at := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	e.mustStatus(e.do("POST", "/jobs", `{"type":"x","run_at":"`+at+`"}`, &j), http.StatusCreated)
	if j.Status != job.StatusScheduled {
		t.Fatalf("run_at: status = %s", j.Status)
	}
	if s, _ := e.b.Stats(context.Background(), job.DefaultQueue); s.Scheduled != 2 {
		t.Fatalf("stats %+v", s)
	}
}

func TestEnqueue_Validation(t *testing.T) {
	e := newEnv(t, Config{MaxBodyBytes: 256})
	cases := map[string]string{
		"missing type":        `{"payload":{}}`,
		"unknown field":       `{"type":"x","max_retry":3}`,
		"malformed JSON":      `{"type":`,
		"trailing data":       `{"type":"x"} {}`,
		"payload not JSON":    `{"type":"x","payload":nope}`,
		"bad delay":           `{"type":"x","delay":"soon"}`,
		"negative delay":      `{"type":"x","delay":"-5s"}`,
		"delay and run_at":    `{"type":"x","delay":"5s","run_at":"2030-01-01T00:00:00Z"}`,
		"bad timeout":         `{"type":"x","timeout":"0s"}`,
		"negative retries":    `{"type":"x","max_retries":-1}`,
		"body over the limit": `{"type":"x","payload":"` + strings.Repeat("a", 300) + `"}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			var er apiv1.Error
			e.mustStatus(e.do("POST", "/jobs", body, &er), http.StatusBadRequest)
			if er.Error == "" {
				t.Fatal("empty error message")
			}
		})
	}
	if qs, _ := e.b.Queues(context.Background()); len(qs) != 0 {
		t.Fatalf("invalid requests created queues: %v", qs)
	}
}

func TestEnqueue_DuplicateIDConflicts(t *testing.T) {
	e := newEnv(t, Config{})
	body := `{"id":"order-1234-receipt","type":"email:send"}`
	e.mustStatus(e.do("POST", "/jobs", body, nil), http.StatusCreated)
	e.mustStatus(e.do("POST", "/jobs", body, nil), http.StatusConflict)
}

func TestGetJob(t *testing.T) {
	e := newEnv(t, Config{})
	j := e.enqueue("x")
	var got apiv1.Job
	e.mustStatus(e.do("GET", "/jobs/"+j.ID, "", &got), http.StatusOK)
	if got.ID != j.ID || got.Status != job.StatusPending {
		t.Fatalf("got %+v", got)
	}
	e.mustStatus(e.do("GET", "/jobs/missing", "", nil), http.StatusNotFound)
}

// ---- cross-cutting --------------------------------------------------------------

func TestAuth(t *testing.T) {
	e := newEnv(t, Config{Token: "s3cret"})
	e.mustStatus(e.do("GET", "/health", "", nil), http.StatusOK) // probes need no token
	rec := e.do("GET", "/stats", "", nil)
	e.mustStatus(rec, http.StatusUnauthorized)
	if rec.Header().Get("WWW-Authenticate") == "" {
		t.Fatal("missing WWW-Authenticate")
	}
	e.mustStatus(e.do("GET", "/stats", "", nil, "Authorization", "Bearer wrong"), http.StatusUnauthorized)
	e.mustStatus(e.do("POST", "/jobs", `{"type":"x"}`, nil), http.StatusUnauthorized)
	e.mustStatus(e.do("GET", "/stats", "", nil, "Authorization", "Bearer s3cret"), http.StatusOK)
}

func TestUnknownRouteIsJSON404(t *testing.T) {
	e := newEnv(t, Config{})
	var er apiv1.Error
	e.mustStatus(e.do("GET", "/nope", "", &er), http.StatusNotFound)
	var er405 apiv1.Error
	rec := e.do("DELETE", "/stats", "", &er405)
	e.mustStatus(rec, http.StatusMethodNotAllowed)
	if rec.Header().Get("Allow") == "" || er405.Error != "method not allowed" {
		t.Fatalf("Allow=%q error=%q", rec.Header().Get("Allow"), er405.Error)
	}
}

// faultyBackend injects failures into an otherwise real broker.
type faultyBackend struct {
	Backend
	err   error
	panic bool
}

func (f faultyBackend) Queues(ctx context.Context) ([]string, error) {
	if f.panic {
		panic("nil pointer somewhere")
	}
	if f.err != nil {
		return nil, f.err
	}
	return f.Backend.Queues(ctx) //nolint:wrapcheck // test double
}

func TestBackendErrorsAreNotLeaked(t *testing.T) {
	e := newEnv(t, Config{})
	srv := New(faultyBackend{Backend: e.b, err: errors.New("dial tcp 10.0.0.7:6379: connection refused")},
		Config{Logger: quiet})
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/stats", nil))
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "10.0.0.7") {
		t.Fatalf("status %d body %s", rec.Code, rec.Body.String())
	}
}

func TestPanicsBecome500(t *testing.T) {
	e := newEnv(t, Config{})
	srv := New(faultyBackend{Backend: e.b, panic: true}, Config{Logger: quiet})
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/stats", nil))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status %d", rec.Code)
	}
}
