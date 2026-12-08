package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/internal/api"
	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/pkg/apiv1"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

type harness struct {
	t   *testing.T
	b   *queue.RedisBroker
	url string
	env map[string]string
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	mr := miniredis.RunT(t)
	b := queue.NewRedisBroker(redis.NewClient(&redis.Options{Addr: mr.Addr()}), queue.Options{})
	t.Cleanup(func() { _ = b.Close() })
	srv := httptest.NewServer(api.New(b, api.Config{
		Token: "tok", Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}))
	t.Cleanup(srv.Close)
	return &harness{t: t, b: b, url: srv.URL, env: map[string]string{"TQ_API_ADDR": srv.URL, "TQ_API_TOKEN": "tok"}}
}

// cli runs the CLI in-process and returns exit code, stdout and stderr.
func (h *harness) cli(args ...string) (int, string, string) {
	h.t.Helper()
	var out, errOut bytes.Buffer
	code := run(context.Background(), args, &out, &errOut, func(k string) string { return h.env[k] })
	return code, out.String(), errOut.String()
}

func (h *harness) deadJob(typ, reason string) *job.Job {
	h.t.Helper()
	ctx := context.Background()
	j, _ := job.New(typ, map[string]string{}, job.WithMaxRetries(0))
	if err := h.b.Enqueue(ctx, j); err != nil {
		h.t.Fatal(err)
	}
	leased, err := h.b.Dequeue(ctx, 0)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := h.b.Nack(ctx, leased, errors.New(reason), 0); err != nil {
		h.t.Fatal(err)
	}
	return j
}

func TestCLI_Health(t *testing.T) {
	h := newHarness(t)
	code, out, _ := h.cli("health")
	if code != exitOK || !strings.Contains(out, "api: ok") || !strings.Contains(out, "redis: ok") {
		t.Fatalf("code=%d out=%q", code, out)
	}
}

func TestCLI_Stats(t *testing.T) {
	h := newHarness(t)
	h.deadJob("email:send", "smtp 550")
	_ = h.b.RegisterWorker(context.Background(), queue.WorkerInfo{ID: "w1", State: queue.WorkerRunning}, time.Minute)

	code, out, errOut := h.cli("stats")
	if code != exitOK {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	for _, want := range []string{"QUEUE", "READY", "PROCESSING", "SCHEDULED", "DEAD", "default", "TOTAL", "workers: 1 active (0 draining)"} {
		if !strings.Contains(out, want) {
			t.Fatalf("stats output missing %q:\n%s", want, out)
		}
	}

	code, out, _ = h.cli("-json", "stats")
	var s apiv1.Stats
	if code != exitOK || json.Unmarshal([]byte(out), &s) != nil || s.Totals.Dead != 1 {
		t.Fatalf("json stats: code=%d out=%q", code, out)
	}
}

func TestCLI_Workers(t *testing.T) {
	h := newHarness(t)
	code, out, _ := h.cli("workers")
	if code != exitOK || !strings.Contains(out, "no live workers") {
		t.Fatalf("code=%d out=%q", code, out)
	}
	_ = h.b.RegisterWorker(context.Background(), queue.WorkerInfo{
		ID: "box-7-abc", Hostname: "box", Queues: []string{"default"}, Concurrency: 4,
		State: queue.WorkerDraining, InFlight: 2, Processed: 99,
	}, time.Minute)
	code, out, _ = h.cli("workers")
	if code != exitOK || !strings.Contains(out, "box-7-abc") || !strings.Contains(out, "draining") ||
		!strings.Contains(out, "2/4") || !strings.Contains(out, "99") {
		t.Fatalf("code=%d out=%q", code, out)
	}
}

func TestCLI_DLQListAndRetry(t *testing.T) {
	h := newHarness(t)
	code, out, _ := h.cli("dlq", "list")
	if code != exitOK || !strings.Contains(out, "empty") {
		t.Fatalf("empty dlq: code=%d out=%q", code, out)
	}

	dead := h.deadJob("image:resize", "decoder: unsupported format\ngoroutine 1 [running]: ...")
	code, out, _ = h.cli("dlq", "list")
	if code != exitOK || !strings.Contains(out, dead.ID) || !strings.Contains(out, "decoder: unsupported format …") {
		t.Fatalf("dlq list: code=%d out=%q", code, out)
	}
	if strings.Contains(out, "goroutine 1") {
		t.Fatal("multi-line error should be trimmed to its first line in table output")
	}

	code, out, _ = h.cli("dlq", "retry", dead.ID)
	if code != exitOK || !strings.Contains(out, dead.ID+" re-enqueued") {
		t.Fatalf("dlq retry: code=%d out=%q", code, out)
	}
	if j, _ := h.b.Get(context.Background(), dead.ID); j.Status != job.StatusPending {
		t.Fatalf("status after retry = %s", j.Status)
	}

	code, _, errOut := h.cli("dlq", "retry", dead.ID) // no longer dead
	if code != exitError || !strings.Contains(errOut, "404") {
		t.Fatalf("retry non-dead: code=%d stderr=%q", code, errOut)
	}
}

func TestCLI_Enqueue(t *testing.T) {
	h := newHarness(t)
	code, out, errOut := h.cli("enqueue", "-type", "email:send", "-payload", `{"to":"a@b.c"}`,
		"-queue", "emails", "-max-retries", "0", "-timeout", "30s")
	if code != exitOK || !strings.Contains(out, "enqueued ") || !strings.Contains(out, "queue emails") {
		t.Fatalf("code=%d out=%q stderr=%q", code, out, errOut)
	}
	id := strings.Fields(out)[1]
	j, err := h.b.Get(context.Background(), id)
	if err != nil || j.MaxRetries != 0 || j.Timeout != 30*time.Second || string(j.Payload) != `{"to":"a@b.c"}` {
		t.Fatalf("stored %+v, %v", j, err)
	}

	code, out, _ = h.cli("enqueue", "-type", "report", "-delay", "1h")
	if code != exitOK || !strings.Contains(out, "status scheduled") || !strings.Contains(out, "runs at") {
		t.Fatalf("delayed: code=%d out=%q", code, out)
	}

	code, out, _ = h.cli("-json", "job", id)
	var got apiv1.Job
	if code != exitOK || json.Unmarshal([]byte(out), &got) != nil || got.ID != id {
		t.Fatalf("job: code=%d out=%q", code, out)
	}
}

func TestCLI_UsageErrors(t *testing.T) {
	h := newHarness(t)
	cases := [][]string{
		{},                             // no command
		{"frobnicate"},                 // unknown command
		{"dlq"},                        // missing subcommand
		{"dlq", "purge"},               // unknown subcommand
		{"dlq", "retry"},               // missing id
		{"dlq", "list", "-limit", "x"}, // bad flag value
		{"dlq", "list", "extra"},       // stray argument
		{"enqueue"},                    // missing -type
		{"enqueue", "-type", "x", "-payload", "{nope"},
		{"enqueue", "-type", "x", "-run-at", "tomorrow"},
		{"job"},
	}
	for _, args := range cases {
		code, _, errOut := h.cli(args...)
		if code != exitUsage || errOut == "" {
			t.Errorf("%q: code=%d stderr=%q, want exit %d with a message", args, code, errOut, exitUsage)
		}
	}
	if code, _, _ := h.cli("-h"); code != exitOK {
		t.Errorf("-h exit = %d", code)
	}
}

func TestCLI_APIErrorsExitNonZero(t *testing.T) {
	h := newHarness(t)
	h.env["TQ_API_TOKEN"] = "wrong"
	code, _, errOut := h.cli("stats")
	if code != exitError || !strings.Contains(errOut, "401") {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	// Flags override the environment.
	code, _, _ = h.cli("-token", "tok", "stats")
	if code != exitOK {
		t.Fatalf("-token override: code=%d", code)
	}
	code, _, errOut = h.cli("-addr", "http://127.0.0.1:1", "-token", "tok", "stats")
	if code != exitError || errOut == "" {
		t.Fatalf("unreachable API: code=%d stderr=%q", code, errOut)
	}
}
