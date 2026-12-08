package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

func TestMux_RoutesByType(t *testing.T) {
	m := NewMux()
	var called string
	m.RegisterFunc("a", func(context.Context, *job.Job) error { called = "a"; return nil })

	if err := m.Handle(context.Background(), &job.Job{Type: "a"}); err != nil || called != "a" {
		t.Fatalf("err=%v called=%q", err, called)
	}
	err := m.Handle(context.Background(), &job.Job{Type: "missing"})
	if !IsPermanent(err) || !errors.Is(err, ErrNoHandler) {
		t.Fatalf("unknown type: err=%v, want permanent ErrNoHandler", err)
	}
}

func TestMux_DuplicatePanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected panic")
		}
	}()
	m := NewMux()
	h := HandlerFunc(func(context.Context, *job.Job) error { return nil })
	m.Register("a", h)
	m.Register("a", h)
}

func TestChain_Order(t *testing.T) {
	var order []string
	mw := func(name string) Middleware {
		return func(next Handler) Handler {
			return HandlerFunc(func(ctx context.Context, j *job.Job) error {
				order = append(order, name)
				return next.Handle(ctx, j)
			})
		}
	}
	h := Chain(HandlerFunc(func(context.Context, *job.Job) error { return nil }), mw("outer"), mw("inner"))
	_ = h.Handle(context.Background(), &job.Job{})
	if len(order) != 2 || order[0] != "outer" || order[1] != "inner" {
		t.Fatalf("order = %v", order)
	}
}
