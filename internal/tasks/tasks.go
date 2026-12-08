// Package tasks contains the example job handlers wired into cmd/worker.
// Real deployments would replace these with their own business logic; they
// exist to demonstrate payload decoding, validation (permanent errors) and
// context-aware long-running work.
package tasks

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ian-Wu2023/taskqueue/internal/worker"
	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// Job types.
const (
	TypeEmailSend   = "email:send"
	TypeImageResize = "image:resize"
)

// EmailPayload is the payload for TypeEmailSend.
type EmailPayload struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

// ImageResizePayload is the payload for TypeImageResize.
type ImageResizePayload struct {
	URL    string `json:"url"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
}

// Register adds every example handler to mux.
func Register(mux *worker.Mux, log *slog.Logger) {
	mux.RegisterFunc(TypeEmailSend, func(ctx context.Context, j *job.Job) error {
		var p EmailPayload
		if err := j.Decode(&p); err != nil {
			return worker.Permanent(err) // malformed payload will never succeed
		}
		if p.To == "" {
			return worker.Permanent(errors.New("email: missing recipient"))
		}
		if err := simulateWork(ctx, 200*time.Millisecond); err != nil {
			return err
		}
		log.Info("email sent", "job_id", j.ID, "to", p.To, "subject", p.Subject)
		return nil
	})

	mux.RegisterFunc(TypeImageResize, func(ctx context.Context, j *job.Job) error {
		var p ImageResizePayload
		if err := j.Decode(&p); err != nil {
			return worker.Permanent(err)
		}
		if p.Width <= 0 || p.Height <= 0 {
			return worker.Permanent(fmt.Errorf("image: invalid size %dx%d", p.Width, p.Height))
		}
		if err := simulateWork(ctx, time.Second); err != nil {
			return err
		}
		log.Info("image resized", "job_id", j.ID, "url", p.URL, "size", fmt.Sprintf("%dx%d", p.Width, p.Height))
		return nil
	})
}

// simulateWork stands in for I/O, returning early if ctx is cancelled.
func simulateWork(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("interrupted: %w", ctx.Err())
	}
}
