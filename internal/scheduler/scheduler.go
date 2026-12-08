// Package scheduler drives the time-based parts of the queue: promoting due
// delayed/retrying jobs and recovering jobs whose worker died.
//
// It is safe to run one per worker process: every Maintainer operation is an
// atomic script, so concurrent schedulers never double-promote a job.
package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/ian-Wu2023/taskqueue/internal/queue"
)

// Config tunes a Scheduler. Zero values select the defaults.
type Config struct {
	Interval  time.Duration // tick period (default 1s)
	BatchSize int           // max jobs moved per script call (default 500)
	Logger    *slog.Logger
}

// Scheduler periodically calls PromoteDue and RequeueExpired.
type Scheduler struct {
	m   queue.Maintainer
	cfg Config
	now func() time.Time
}

// New creates a Scheduler.
func New(m queue.Maintainer, cfg Config) *Scheduler {
	if cfg.Interval <= 0 {
		cfg.Interval = time.Second
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 500
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Scheduler{m: m, cfg: cfg, now: time.Now}
}

// Run ticks until ctx is cancelled. It always returns nil; errors are
// logged and retried on the next tick.
func (s *Scheduler) Run(ctx context.Context) error {
	t := time.NewTicker(s.cfg.Interval)
	defer t.Stop()
	for {
		s.Tick(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Tick performs one maintenance pass, draining full batches so a backlog
// clears in a single tick.
func (s *Scheduler) Tick(ctx context.Context) {
	s.drain(ctx, "promoted due jobs", s.m.PromoteDue)
	s.drain(ctx, "recovered expired leases", s.m.RequeueExpired)
}

func (s *Scheduler) drain(ctx context.Context, msg string,
	fn func(context.Context, time.Time, int) (int, error),
) {
	total := 0
	for ctx.Err() == nil {
		n, err := fn(ctx, s.now(), s.cfg.BatchSize)
		total += n
		if err != nil {
			s.cfg.Logger.Error("scheduler: "+msg+" failed", "err", err)
			break
		}
		if n < s.cfg.BatchSize {
			break
		}
	}
	if total > 0 {
		s.cfg.Logger.Info("scheduler: "+msg, "count", total)
	}
}
