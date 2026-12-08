// Command server runs the taskqueue REST API.
//
//	server -addr :8080 -redis-addr localhost:6379
//
// Set TQ_API_TOKEN (or -token) to require a bearer token on every endpoint
// except /health.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/internal/api"
	"github.com/ian-Wu2023/taskqueue/internal/queue"
)

func main() {
	if err := run(); err != nil {
		slog.Error("server exited with error", "err", err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", envOr("TQ_API_LISTEN", ":8080"), "listen address (env TQ_API_LISTEN)")
	redisAddr := flag.String("redis-addr", envOr("REDIS_ADDR", "localhost:6379"), "Redis address (env REDIS_ADDR)")
	prefix := flag.String("redis-prefix", envOr("REDIS_PREFIX", "tq"), "key prefix (env REDIS_PREFIX)")
	token := flag.String("token", os.Getenv("TQ_API_TOKEN"), "bearer token required by the API (env TQ_API_TOKEN; empty = no auth)")
	logLevel := flag.String("log-level", "info", "debug|info|warn|error")
	flag.Parse()

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return fmt.Errorf("invalid -log-level: %w", err)
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	broker := queue.NewRedisBroker(redis.NewClient(&redis.Options{Addr: *redisAddr}), queue.Options{Prefix: *prefix})
	defer func() { _ = broker.Close() }()

	if *token == "" {
		log.Warn("API authentication disabled: anyone who can reach this port can enqueue and retry jobs")
	}
	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.New(broker, api.Config{Token: *token, Logger: log}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}

	errc := make(chan error, 1)
	go func() {
		log.Info("api listening", "addr", *addr, "redis", *redisAddr)
		errc <- srv.ListenAndServe()
	}()

	select {
	case err := <-errc:
		return fmt.Errorf("listen: %w", err)
	case <-ctx.Done():
	}
	log.Info("shutting down api")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
