package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/internal/api"
	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/pkg/apiv1"
	"github.com/ian-Wu2023/taskqueue/pkg/client"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// newStack runs the real API over a miniredis broker.
func newStack(t *testing.T, token string) (*client.Client, *queue.RedisBroker, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	b := queue.NewRedisBroker(redis.NewClient(&redis.Options{Addr: mr.Addr()}), queue.Options{})
	t.Cleanup(func() { _ = b.Close() })
	srv := httptest.NewServer(api.New(b, api.Config{
		Token: token, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}))
	t.Cleanup(srv.Close)
	return client.New(srv.URL+"/", client.WithToken(token)), b, mr // trailing slash is tolerated
}

func TestClient_EndToEnd(t *testing.T) {
	ctx := context.Background()
	c, b, _ := newStack(t, "tok")

	h, err := c.Health(ctx)
	if err != nil || h.Status != "ok" {
		t.Fatalf("health = %+v, %v", h, err)
	}

	retries := 0
	j, err := c.Enqueue(ctx, apiv1.EnqueueRequest{
		Type: "email:send", Payload: json.RawMessage(`{"to":"x@y.z"}`), Queue: "emails", MaxRetries: &retries,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.GetJob(ctx, j.ID)
	if err != nil || got.Type != "email:send" || got.Queue != "emails" {
		t.Fatalf("get = %+v, %v", got, err)
	}

	// Fail it so it lands in the DLQ.
	leased, _ := b.Dequeue(ctx, 0, "emails")
	_ = b.Nack(ctx, leased, errors.New("smtp 550"), 0)

	s, err := c.Stats(ctx)
	if err != nil || s.Totals.Dead != 1 {
		t.Fatalf("stats = %+v, %v", s, err)
	}
	d, err := c.ListDLQ(ctx, "emails", 0, 10)
	if err != nil || len(d.Jobs) != 1 || d.Jobs[0].Error != "smtp 550" || d.Limit != 10 {
		t.Fatalf("dlq = %+v, %v", d, err)
	}
	r, err := c.RetryDLQ(ctx, j.ID)
	if err != nil || r.Status != job.StatusPending {
		t.Fatalf("retry = %+v, %v", r, err)
	}

	_ = b.RegisterWorker(ctx, queue.WorkerInfo{ID: "w1", State: queue.WorkerRunning}, time.Minute)
	ws, err := c.Workers(ctx)
	if err != nil || len(ws) != 1 || ws[0].ID != "w1" {
		t.Fatalf("workers = %+v, %v", ws, err)
	}
}

func TestClient_TypedErrors(t *testing.T) {
	ctx := context.Background()
	c, _, _ := newStack(t, "")

	_, err := c.RetryDLQ(ctx, "missing")
	if !client.IsNotFound(err) {
		t.Fatalf("err = %v, want 404", err)
	}
	req := apiv1.EnqueueRequest{ID: "fixed-id", Type: "x"}
	if _, err := c.Enqueue(ctx, req); err != nil {
		t.Fatal(err)
	}
	_, err = c.Enqueue(ctx, req)
	if !client.IsConflict(err) {
		t.Fatalf("err = %v, want 409", err)
	}
	var ae *client.APIError
	_, err = c.Enqueue(ctx, apiv1.EnqueueRequest{})
	if !errors.As(err, &ae) || ae.StatusCode != http.StatusBadRequest || ae.Message == "" {
		t.Fatalf("err = %v, want 400 with server message", err)
	}
}

func TestClient_AuthFailure(t *testing.T) {
	_, b, _ := newStack(t, "right")
	srv := httptest.NewServer(api.New(b, api.Config{Token: "right", Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}))
	defer srv.Close()
	_, err := client.New(srv.URL, client.WithToken("wrong")).Stats(context.Background())
	var ae *client.APIError
	if !errors.As(err, &ae) || ae.StatusCode != http.StatusUnauthorized {
		t.Fatalf("err = %v, want 401", err)
	}
}

func TestClient_HealthUnavailableStillDecodesBody(t *testing.T) {
	c, _, mr := newStack(t, "")
	mr.Close()
	h, err := c.Health(context.Background())
	var ae *client.APIError
	if !errors.As(err, &ae) || ae.StatusCode != http.StatusServiceUnavailable || h.Status != "unavailable" {
		t.Fatalf("health = %+v, err = %v", h, err)
	}
}

func TestClient_ConnectionRefused(t *testing.T) {
	_, err := client.New("http://127.0.0.1:1").Stats(context.Background())
	var ae *client.APIError
	if err == nil || errors.As(err, &ae) {
		t.Fatalf("err = %v, want a transport error", err)
	}
}
