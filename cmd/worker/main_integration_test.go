//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/internal/tasks"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// TestWorkerBinary_SignalHandling builds the real binary, sends it SIGTERM
// while a job is running, and checks the process-level contract: exit code
// and what happened to the in-flight job.
func TestWorkerBinary_SignalHandling(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	bin := filepath.Join(t.TempDir(), "worker")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}

	cases := []struct {
		name            string
		shutdownTimeout string
		wantExit        int
		wantStatus      job.Status
	}{
		{"drains in-flight job", "10s", 0, job.StatusCompleted},
		{"aborts and requeues after timeout", "100ms", 1, job.StatusPending},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			rdb := redis.NewClient(&redis.Options{Addr: addr})
			var rb [6]byte
			_, _ = rand.Read(rb[:])
			prefix := "tqtest:" + hex.EncodeToString(rb[:])
			b := queue.NewRedisBroker(rdb, queue.Options{Prefix: prefix})
			t.Cleanup(func() {
				iter := rdb.Scan(ctx, 0, prefix+":*", 500).Iterator()
				for key := range iter.Vals(ctx) {
					rdb.Del(ctx, key)
				}
				_ = b.Close()
			})

			// image:resize takes ~1s, long enough to signal mid-job.
			j, _ := job.New(tasks.TypeImageResize, tasks.ImageResizePayload{URL: "x", Width: 1, Height: 1})
			if err := b.Enqueue(ctx, j); err != nil {
				t.Fatal(err)
			}

			var out bytes.Buffer
			cmd := exec.CommandContext(t.Context(), bin, "-redis-addr", addr, "-redis-prefix", prefix,
				"-concurrency", "2", "-shutdown-timeout", tc.shutdownTimeout)
			cmd.Stdout, cmd.Stderr = &out, &out
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}

			deadline := time.Now().Add(5 * time.Second)
			for {
				got, _ := b.Get(ctx, j.ID)
				if got != nil && got.Status == job.StatusActive {
					break
				}
				if time.Now().After(deadline) {
					_ = cmd.Process.Kill()
					t.Fatalf("job never became active\n%s", out.String())
				}
				time.Sleep(10 * time.Millisecond)
			}

			_ = cmd.Process.Signal(syscall.SIGTERM)
			errc := make(chan error, 1)
			go func() { errc <- cmd.Wait() }()
			var err error
			select {
			case err = <-errc:
			case <-time.After(15 * time.Second):
				_ = cmd.Process.Kill()
				t.Fatalf("worker did not exit after SIGTERM\n%s", out.String())
			}

			code := 0
			var ee *exec.ExitError
			if errors.As(err, &ee) {
				code = ee.ExitCode()
			} else if err != nil {
				t.Fatal(err)
			}
			if code != tc.wantExit {
				t.Fatalf("exit code = %d, want %d\n%s", code, tc.wantExit, out.String())
			}
			got, _ := b.Get(ctx, j.ID)
			if got.Status != tc.wantStatus || got.RetryCount != 0 {
				t.Fatalf("job after shutdown: status=%s retries=%d, want %s/0\n%s",
					got.Status, got.RetryCount, tc.wantStatus, out.String())
			}
		})
	}
}
