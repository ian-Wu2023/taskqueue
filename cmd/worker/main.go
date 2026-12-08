// Command worker consumes jobs from Redis and executes them.
//
//	worker -concurrency 16 -queues critical,default,low
//
// On SIGINT/SIGTERM it stops leasing new jobs, waits up to
// -shutdown-timeout for in-flight jobs, then exits. Exit status is 0 after a
// clean drain and 1 if jobs had to be aborted (they are requeued).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/internal/queue"
	"github.com/ian-Wu2023/taskqueue/internal/tasks"
	"github.com/ian-Wu2023/taskqueue/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("worker exited with error", "err", err)
		os.Exit(1)
	}
}

type flags struct {
	redisAddr         string
	redisPrefix       string
	concurrency       int
	queues            string
	shutdownTimeout   time.Duration
	jobTimeout        time.Duration
	visibilityTimeout time.Duration
	logLevel          string
}

func parseFlags() flags {
	var f flags
	flag.StringVar(&f.redisAddr, "redis-addr", envOr("REDIS_ADDR", "localhost:6379"), "Redis address (env REDIS_ADDR)")
	flag.StringVar(&f.redisPrefix, "redis-prefix", envOr("REDIS_PREFIX", "tq"), "key prefix (env REDIS_PREFIX)")
	flag.IntVar(&f.concurrency, "concurrency", runtime.NumCPU(), "max jobs processed concurrently")
	flag.StringVar(&f.queues, "queues", "default", "comma-separated queues, highest priority first")
	flag.DurationVar(&f.shutdownTimeout, "shutdown-timeout", 30*time.Second, "max wait for in-flight jobs on shutdown")
	flag.DurationVar(&f.jobTimeout, "job-timeout", worker.DefaultJobTimeout, "default per-job execution limit; a job's own timeout overrides it (negative = none)")
	flag.DurationVar(&f.visibilityTimeout, "visibility-timeout", 30*time.Second, "lease duration before a job is presumed lost")
	flag.StringVar(&f.logLevel, "log-level", "info", "debug|info|warn|error")
	flag.Parse()
	return f
}

func run() error {
	f := parseFlags()

	var level slog.Level
	if err := level.UnmarshalText([]byte(f.logLevel)); err != nil {
		return fmt.Errorf("invalid -log-level: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)

	// First SIGINT/SIGTERM starts a graceful drain. stop() restores default
	// signal behaviour, so a second Ctrl-C kills the process immediately.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		stop()
		log.Info("shutdown signal received; draining (signal again to force quit)")
	}()

	rdb := redis.NewClient(&redis.Options{Addr: f.redisAddr})
	broker := queue.NewRedisBroker(rdb, queue.Options{
		Prefix:            f.redisPrefix,
		VisibilityTimeout: f.visibilityTimeout,
	})
	defer func() { _ = broker.Close() }()

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := broker.Ping(pingCtx); err != nil {
		return fmt.Errorf("connect to redis at %s: %w", f.redisAddr, err)
	}

	mux := worker.NewMux()
	tasks.Register(mux, log)

	pool := worker.NewPool(broker, mux, worker.Config{
		Queues:            splitQueues(f.queues),
		Concurrency:       f.concurrency,
		ShutdownTimeout:   f.shutdownTimeout,
		JobTimeout:        f.jobTimeout,
		HeartbeatInterval: f.visibilityTimeout / 3,
		LeaseExtension:    f.visibilityTimeout,
		Logger:            log,
	})

	// Blocks until signal + drain. The pool also runs the scheduler poller
	// (delayed jobs, retry backoffs, expired-lease recovery) in the background.
	err := pool.Run(ctx)
	if errors.Is(err, worker.ErrShutdownTimeout) {
		return err //nolint:wrapcheck // already descriptive
	}
	log.Info("worker exited cleanly")
	return nil
}

func splitQueues(s string) []string {
	var out []string
	for _, q := range strings.Split(s, ",") {
		if q = strings.TrimSpace(q); q != "" {
			out = append(out, q)
		}
	}
	return out
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
