package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

type fakeMaintainer struct {
	promoteQueue []int // results returned by successive PromoteDue calls
	promoteCalls int
	reapErr      error
	reapCalls    int
}

func (f *fakeMaintainer) PromoteDue(context.Context, time.Time, int) (int, error) {
	f.promoteCalls++
	if len(f.promoteQueue) == 0 {
		return 0, nil
	}
	n := f.promoteQueue[0]
	f.promoteQueue = f.promoteQueue[1:]
	return n, nil
}

func (f *fakeMaintainer) RequeueExpired(context.Context, time.Time, int) (int, error) {
	f.reapCalls++
	return 0, f.reapErr
}

func TestTick_DrainsFullBatchesThenStops(t *testing.T) {
	m := &fakeMaintainer{promoteQueue: []int{10, 10, 3}}
	s := New(m, Config{BatchSize: 10, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	s.Tick(context.Background())
	if m.promoteCalls != 3 {
		t.Fatalf("PromoteDue calls = %d, want 3 (two full batches + a partial)", m.promoteCalls)
	}
	if m.reapCalls != 1 {
		t.Fatalf("RequeueExpired calls = %d, want 1", m.reapCalls)
	}
}

func TestTick_ErrorStopsDrainWithoutPanicking(t *testing.T) {
	m := &fakeMaintainer{reapErr: errors.New("redis down")}
	s := New(m, Config{BatchSize: 10, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	s.Tick(context.Background())
	if m.reapCalls != 1 {
		t.Fatalf("RequeueExpired calls = %d, want 1", m.reapCalls)
	}
}
