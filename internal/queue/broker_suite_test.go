package queue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// fakeClock is a manually advanced clock for deterministic lease and
// schedule tests.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// brokerEnv is what each backend (miniredis / real Redis) supplies.
type brokerEnv struct {
	b     *RedisBroker
	rdb   redis.UniversalClient
	clock *fakeClock
}

type brokerFactory func(t *testing.T, opts Options) brokerEnv

// runBrokerSuite exercises the full Broker contract. It is shared by the
// miniredis unit tests and the real-Redis integration tests.
func runBrokerSuite(t *testing.T, newEnv brokerFactory) {
	ctx := context.Background()
	mk := func(t *testing.T, typ string, opts ...job.Option) *job.Job {
		t.Helper()
		j, err := job.New(typ, map[string]int{"n": 1}, opts...)
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	mustDequeue := func(t *testing.T, b *RedisBroker, queues ...string) *job.Job {
		t.Helper()
		j, err := b.Dequeue(ctx, 0, queues...)
		if err != nil {
			t.Fatalf("dequeue: %v", err)
		}
		return j
	}

	t.Run("EnqueueDequeueFIFO", func(t *testing.T) {
		e := newEnv(t, Options{})
		var ids []string
		for range 3 {
			j := mk(t, "a")
			ids = append(ids, j.ID)
			if err := e.b.Enqueue(ctx, j); err != nil {
				t.Fatal(err)
			}
		}
		for _, want := range ids {
			got := mustDequeue(t, e.b)
			if got.ID != want {
				t.Fatalf("got %s, want %s (FIFO)", got.ID, want)
			}
			if got.Status != job.StatusActive || got.LeaseID == "" {
				t.Fatalf("dequeued job not leased: %+v", got)
			}
			if string(got.Payload) != `{"n":1}` {
				t.Fatalf("payload = %s", got.Payload)
			}
		}
		if _, err := e.b.Dequeue(ctx, 0); !errors.Is(err, ErrNoJob) {
			t.Fatalf("empty queue: err = %v, want ErrNoJob", err)
		}
	})

	t.Run("DuplicateID", func(t *testing.T) {
		e := newEnv(t, Options{})
		j := mk(t, "a")
		if err := e.b.Enqueue(ctx, j); err != nil {
			t.Fatal(err)
		}
		if err := e.b.Enqueue(ctx, j); !errors.Is(err, ErrDuplicate) {
			t.Fatalf("err = %v, want ErrDuplicate", err)
		}
	})

	t.Run("InvalidJobRejected", func(t *testing.T) {
		e := newEnv(t, Options{})
		if err := e.b.Enqueue(ctx, &job.Job{ID: "x", Queue: "q"}); !errors.Is(err, job.ErrMissingType) {
			t.Fatalf("err = %v", err)
		}
	})

	t.Run("QueuePriority", func(t *testing.T) {
		e := newEnv(t, Options{})
		low, high := mk(t, "a", job.WithQueue("low")), mk(t, "a", job.WithQueue("high"))
		_ = e.b.Enqueue(ctx, low)
		_ = e.b.Enqueue(ctx, high)
		if got := mustDequeue(t, e.b, "high", "low"); got.ID != high.ID {
			t.Fatal("expected high-priority queue first")
		}
		if got := mustDequeue(t, e.b, "high", "low"); got.ID != low.ID {
			t.Fatal("expected fallback to low queue")
		}
	})

	t.Run("DequeueWaitsForJob", func(t *testing.T) {
		e := newEnv(t, Options{PollInterval: 10 * time.Millisecond})
		j := mk(t, "a")
		go func() {
			time.Sleep(50 * time.Millisecond)
			_ = e.b.Enqueue(ctx, j)
		}()
		got, err := e.b.Dequeue(ctx, 2*time.Second)
		if err != nil || got.ID != j.ID {
			t.Fatalf("got %v, %v", got, err)
		}
	})

	t.Run("DequeueHonoursContext", func(t *testing.T) {
		e := newEnv(t, Options{PollInterval: 10 * time.Millisecond})
		cctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		if _, err := e.b.Dequeue(cctx, time.Minute); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want DeadlineExceeded", err)
		}
	})

	t.Run("AckCompletesAndRetains", func(t *testing.T) {
		e := newEnv(t, Options{CompletedRetention: time.Hour})
		_ = e.b.Enqueue(ctx, mk(t, "a"))
		j := mustDequeue(t, e.b)
		if err := e.b.Ack(ctx, j); err != nil {
			t.Fatal(err)
		}
		got, err := e.b.Get(ctx, j.ID)
		if err != nil || got.Status != job.StatusCompleted || got.LeaseID != "" {
			t.Fatalf("got %+v, %v", got, err)
		}
		if ttl := e.rdb.TTL(ctx, e.b.jobKey(j.ID)).Val(); ttl <= 0 || ttl > time.Hour {
			t.Fatalf("ttl = %v, want (0, 1h]", ttl)
		}
		if s, _ := e.b.Stats(ctx, job.DefaultQueue); s.Active != 0 || s.Pending != 0 {
			t.Fatalf("stats after ack: %+v", s)
		}
		if err := e.b.Ack(ctx, j); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("double ack: err = %v, want ErrLeaseLost", err)
		}
	})

	t.Run("AckDeletesWithNegativeRetention", func(t *testing.T) {
		e := newEnv(t, Options{CompletedRetention: -1})
		_ = e.b.Enqueue(ctx, mk(t, "a"))
		j := mustDequeue(t, e.b)
		if err := e.b.Ack(ctx, j); err != nil {
			t.Fatal(err)
		}
		if _, err := e.b.Get(ctx, j.ID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("NackRetriesThenDeadLetters", func(t *testing.T) {
		e := newEnv(t, Options{})
		_ = e.b.Enqueue(ctx, mk(t, "a", job.WithMaxRetries(2)))
		for attempt := 1; attempt <= 3; attempt++ {
			j := mustDequeue(t, e.b)
			if err := e.b.Nack(ctx, j, fmt.Errorf("boom %d", attempt), time.Minute); err != nil {
				t.Fatal(err)
			}
			if attempt <= 2 {
				if j.Status != job.StatusRetrying || j.RetryCount != attempt {
					t.Fatalf("attempt %d: %+v", attempt, j)
				}
				// Not due yet.
				if n, _ := e.b.PromoteDue(ctx, e.clock.Now(), 10); n != 0 {
					t.Fatalf("promoted %d jobs before backoff elapsed", n)
				}
				e.clock.Advance(time.Minute)
				if n, _ := e.b.PromoteDue(ctx, e.clock.Now(), 10); n != 1 {
					t.Fatalf("promoted %d, want 1", n)
				}
				continue
			}
			if j.Status != job.StatusDead || j.RetryCount != 2 || j.LastError != "boom 3" {
				t.Fatalf("final: %+v", j)
			}
		}
		dead, err := e.b.ListDead(ctx, job.DefaultQueue, 0, 10)
		if err != nil || len(dead) != 1 || dead[0].Status != job.StatusDead {
			t.Fatalf("ListDead = %v, %v", dead, err)
		}
	})

	t.Run("MoveToDLQSkipsRetries", func(t *testing.T) {
		e := newEnv(t, Options{})
		_ = e.b.Enqueue(ctx, mk(t, "a", job.WithMaxRetries(5)))
		j := mustDequeue(t, e.b)
		if err := e.b.MoveToDLQ(ctx, j, errors.New("bad payload")); err != nil {
			t.Fatal(err)
		}
		s, _ := e.b.Stats(ctx, job.DefaultQueue)
		if s.Dead != 1 || s.Active != 0 || j.RetryCount != 0 {
			t.Fatalf("stats %+v job %+v", s, j)
		}
	})

	t.Run("RetryDead", func(t *testing.T) {
		e := newEnv(t, Options{})
		_ = e.b.Enqueue(ctx, mk(t, "a", job.WithMaxRetries(0)))
		j := mustDequeue(t, e.b)
		_ = e.b.Nack(ctx, j, errors.New("x"), 0)
		if err := e.b.RetryDead(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
		got := mustDequeue(t, e.b)
		if got.ID != j.ID || got.RetryCount != 0 {
			t.Fatalf("got %+v", got)
		}
		if err := e.b.RetryDead(ctx, j.ID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("retrying a non-dead job: err = %v", err)
		}
	})

	t.Run("ScheduleAndPromote", func(t *testing.T) {
		e := newEnv(t, Options{})
		j := mk(t, "a")
		if err := e.b.EnqueueAt(ctx, j, e.clock.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		if _, err := e.b.Dequeue(ctx, 0); !errors.Is(err, ErrNoJob) {
			t.Fatal("scheduled job must not be dequeued early")
		}
		if s, _ := e.b.Stats(ctx, job.DefaultQueue); s.Scheduled != 1 {
			t.Fatalf("stats %+v", s)
		}
		e.clock.Advance(time.Hour)
		if n, err := e.b.PromoteDue(ctx, e.clock.Now(), 100); n != 1 || err != nil {
			t.Fatalf("promote = %d, %v", n, err)
		}
		if got := mustDequeue(t, e.b); got.ID != j.ID {
			t.Fatal("wrong job")
		}
	})

	t.Run("EnqueueWithFutureScheduledAtSchedules", func(t *testing.T) {
		e := newEnv(t, Options{})
		j := mk(t, "a")
		j.ScheduledAt = e.clock.Now().Add(time.Minute)
		_ = e.b.Enqueue(ctx, j)
		if s, _ := e.b.Stats(ctx, job.DefaultQueue); s.Scheduled != 1 || s.Pending != 0 {
			t.Fatalf("stats %+v", s)
		}
	})

	t.Run("ExpiredLeaseIsRecoveredAndCounted", func(t *testing.T) {
		e := newEnv(t, Options{VisibilityTimeout: 10 * time.Second})
		_ = e.b.Enqueue(ctx, mk(t, "a", job.WithMaxRetries(1)))
		crashed := mustDequeue(t, e.b) // worker "crashes": never acks

		if n, _ := e.b.RequeueExpired(ctx, e.clock.Now(), 10); n != 0 {
			t.Fatal("lease reaped before expiry")
		}
		e.clock.Advance(11 * time.Second)
		if n, _ := e.b.RequeueExpired(ctx, e.clock.Now(), 10); n != 1 {
			t.Fatal("expired lease not reaped")
		}
		second := mustDequeue(t, e.b)
		if second.ID != crashed.ID || second.RetryCount != 1 {
			t.Fatalf("redelivered: %+v", second)
		}
		// The original (zombie) worker wakes up and tries to ack: rejected.
		if err := e.b.Ack(ctx, crashed); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("zombie ack: err = %v, want ErrLeaseLost", err)
		}
		// Second crash exhausts the retry budget: poison pill goes to DLQ.
		e.clock.Advance(11 * time.Second)
		_, _ = e.b.RequeueExpired(ctx, e.clock.Now(), 10)
		got, _ := e.b.Get(ctx, crashed.ID)
		if got.Status != job.StatusDead {
			t.Fatalf("poison pill status = %s, want dead", got.Status)
		}
	})

	t.Run("ExtendLease", func(t *testing.T) {
		e := newEnv(t, Options{VisibilityTimeout: 10 * time.Second})
		_ = e.b.Enqueue(ctx, mk(t, "a"))
		j := mustDequeue(t, e.b)
		e.clock.Advance(8 * time.Second)
		if err := e.b.ExtendLease(ctx, j, 10*time.Second); err != nil {
			t.Fatal(err)
		}
		e.clock.Advance(8 * time.Second) // 16s after dequeue, 8s after extension
		if n, _ := e.b.RequeueExpired(ctx, e.clock.Now(), 10); n != 0 {
			t.Fatal("extended lease was reaped")
		}
		if err := e.b.Ack(ctx, j); err != nil {
			t.Fatal(err)
		}
		if err := e.b.ExtendLease(ctx, j, time.Second); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("extend after ack: err = %v", err)
		}
	})

	t.Run("RequeueDoesNotCountAttempt", func(t *testing.T) {
		e := newEnv(t, Options{})
		first, second := mk(t, "a"), mk(t, "a")
		_ = e.b.Enqueue(ctx, first)
		_ = e.b.Enqueue(ctx, second)
		j := mustDequeue(t, e.b)
		if err := e.b.Requeue(ctx, j); err != nil {
			t.Fatal(err)
		}
		got := mustDequeue(t, e.b)
		if got.ID != first.ID || got.RetryCount != 0 {
			t.Fatalf("requeued job should be at head with no attempt counted: %+v", got)
		}
	})

	t.Run("ConcurrentConsumersNeverShareAJob", func(t *testing.T) {
		e := newEnv(t, Options{PollInterval: 5 * time.Millisecond})
		const n = 200
		for range n {
			_ = e.b.Enqueue(ctx, mk(t, "a"))
		}
		var seen sync.Map
		var count, dupes atomic.Int64
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					j, err := e.b.Dequeue(ctx, 20*time.Millisecond)
					if errors.Is(err, ErrNoJob) {
						return
					}
					if err != nil {
						t.Error(err)
						return
					}
					if _, loaded := seen.LoadOrStore(j.ID, true); loaded {
						dupes.Add(1)
					}
					count.Add(1)
					if err := e.b.Ack(ctx, j); err != nil {
						t.Error(err)
					}
				}
			}()
		}
		wg.Wait()
		if count.Load() != n || dupes.Load() != 0 {
			t.Fatalf("processed %d (want %d), duplicates %d", count.Load(), n, dupes.Load())
		}
	})

	// ---- delayed / scheduled execution -----------------------------------

	score := func(t *testing.T, e brokerEnv, key, id string) time.Time {
		t.Helper()
		s, err := e.rdb.ZScore(ctx, key, id).Result()
		if err != nil {
			t.Fatalf("ZSCORE %s %s: %v", key, id, err)
		}
		return time.UnixMilli(int64(s)).UTC()
	}

	t.Run("EnqueueInStoresJobInZSetScoredByRunTime", func(t *testing.T) {
		e := newEnv(t, Options{})
		j := mk(t, "a")
		if err := e.b.EnqueueIn(ctx, j, 90*time.Second); err != nil {
			t.Fatal(err)
		}
		due := e.clock.Now().Add(90 * time.Second)
		if got := score(t, e, e.b.scheduledKey(j.Queue), j.ID); !got.Equal(due) {
			t.Fatalf("zset score = %v, want %v", got, due)
		}
		stored, _ := e.b.Get(ctx, j.ID)
		if stored.Status != job.StatusScheduled || !stored.ScheduledAt.Equal(due) {
			t.Fatalf("stored %+v", stored)
		}
		if _, err := e.b.Dequeue(ctx, 0); !errors.Is(err, ErrNoJob) {
			t.Fatal("delayed job dequeued before it was due")
		}

		e.clock.Advance(89 * time.Second)
		if n, _ := e.b.PromoteDue(ctx, e.clock.Now(), 10); n != 0 {
			t.Fatal("promoted 1s early")
		}
		e.clock.Advance(time.Second)
		if n, _ := e.b.PromoteDue(ctx, e.clock.Now(), 10); n != 1 {
			t.Fatal("not promoted when due")
		}
		if got := mustDequeue(t, e.b); got.ID != j.ID {
			t.Fatal("wrong job")
		}
	})

	t.Run("EnqueueAtPromotesInDueOrder", func(t *testing.T) {
		e := newEnv(t, Options{})
		now := e.clock.Now()
		later, sooner := mk(t, "a"), mk(t, "a")
		_ = e.b.EnqueueAt(ctx, later, now.Add(time.Minute))
		_ = e.b.EnqueueAt(ctx, sooner, now.Add(30*time.Second))
		e.clock.Advance(time.Minute)
		if n, _ := e.b.PromoteDue(ctx, e.clock.Now(), 10); n != 2 {
			t.Fatalf("promoted %d, want 2", n)
		}
		if got := mustDequeue(t, e.b); got.ID != sooner.ID {
			t.Fatal("earlier-due job should run first")
		}
	})

	t.Run("EnqueueAtInThePastRunsImmediately", func(t *testing.T) {
		e := newEnv(t, Options{})
		j := mk(t, "a")
		_ = e.b.EnqueueAt(ctx, j, e.clock.Now().Add(-time.Hour))
		if got := mustDequeue(t, e.b); got.ID != j.ID {
			t.Fatal("past-dated job not immediately available")
		}
	})

	t.Run("ConcurrentPollersPromoteEachJobExactlyOnce", func(t *testing.T) {
		e := newEnv(t, Options{})
		const n = 300
		for range n {
			_ = e.b.EnqueueIn(ctx, mk(t, "a"), time.Second)
		}
		e.clock.Advance(time.Second)
		var total atomic.Int64
		var wg sync.WaitGroup
		for range 8 { // 8 worker processes' pollers racing
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					moved, err := e.b.PromoteDue(ctx, e.clock.Now(), 7)
					if err != nil {
						t.Error(err)
						return
					}
					if moved == 0 {
						return
					}
					total.Add(int64(moved))
				}
			}()
		}
		wg.Wait()
		ids := e.rdb.LRange(ctx, e.b.pendingKey(job.DefaultQueue), 0, -1).Val()
		uniq := map[string]bool{}
		for _, id := range ids {
			uniq[id] = true
		}
		if total.Load() != n || len(ids) != n || len(uniq) != n {
			t.Fatalf("promoted=%d pending=%d unique=%d, want %d each", total.Load(), len(ids), len(uniq), n)
		}
	})

	// ---- retry backoff ----------------------------------------------------

	t.Run("NackSchedulesRetryAtBackoffDelay", func(t *testing.T) {
		e := newEnv(t, Options{})
		_ = e.b.Enqueue(ctx, mk(t, "a", job.WithMaxRetries(3)))
		j := mustDequeue(t, e.b)
		failedAt := e.clock.Now()
		if err := e.b.Nack(ctx, j, errors.New("upstream 503"), 45*time.Second); err != nil {
			t.Fatal(err)
		}
		due := failedAt.Add(45 * time.Second)
		if got := score(t, e, e.b.scheduledKey(j.Queue), j.ID); !got.Equal(due) {
			t.Fatalf("retry score = %v, want %v", got, due)
		}
		stored, _ := e.b.Get(ctx, j.ID)
		if stored.Status != job.StatusRetrying || stored.RetryCount != 1 ||
			stored.LastError != "upstream 503" || !stored.ScheduledAt.Equal(due) || !stored.FailedAt.IsZero() {
			t.Fatalf("stored %+v", stored)
		}
		s, _ := e.b.Stats(ctx, j.Queue)
		if s.Active != 0 || s.Scheduled != 1 || s.Pending != 0 {
			t.Fatalf("stats %+v", s)
		}
	})

	// ---- dead-letter queue --------------------------------------------------

	t.Run("DLQPreservesErrorAndFailureTime", func(t *testing.T) {
		e := newEnv(t, Options{})
		_ = e.b.Enqueue(ctx, mk(t, "a", job.WithMaxRetries(1)))

		j := mustDequeue(t, e.b)
		_ = e.b.Nack(ctx, j, errors.New("first failure"), time.Second)
		e.clock.Advance(time.Second)
		_, _ = e.b.PromoteDue(ctx, e.clock.Now(), 10)

		j = mustDequeue(t, e.b)
		e.clock.Advance(500 * time.Millisecond)
		diedAt := e.clock.Now()
		// RetryCount (1) >= MaxRetries (1): the broker must dead-letter,
		// whatever delay the worker proposes.
		if err := e.b.Nack(ctx, j, errors.New("final failure"), time.Hour); err != nil {
			t.Fatal(err)
		}
		if j.Status != job.StatusDead || !j.FailedAt.Equal(diedAt) {
			t.Fatalf("in-memory job %+v", j)
		}

		dead, _ := e.b.ListDead(ctx, j.Queue, 0, 10)
		if len(dead) != 1 {
			t.Fatalf("dlq has %d jobs", len(dead))
		}
		d := dead[0]
		if d.ID != j.ID || d.Status != job.StatusDead || d.LastError != "final failure" ||
			d.RetryCount != 1 || !d.FailedAt.Equal(diedAt) || string(d.Payload) != `{"n":1}` {
			t.Fatalf("dead job lost details: %+v", d)
		}
		if got := score(t, e, e.b.deadKey(j.Queue), j.ID); !got.Equal(diedAt) {
			t.Fatalf("dlq score = %v, want failure time %v", got, diedAt)
		}
		if s, _ := e.b.Stats(ctx, j.Queue); s.Scheduled != 0 || s.Active != 0 || s.Pending != 0 || s.Dead != 1 {
			t.Fatalf("job must live only in the DLQ: %+v", s)
		}

		// Resurrecting it clears the failure timestamp but keeps the error.
		if err := e.b.RetryDead(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
		r, _ := e.b.Get(ctx, j.ID)
		if !r.FailedAt.IsZero() || r.Status != job.StatusPending || r.LastError != "final failure" {
			t.Fatalf("after RetryDead: %+v", r)
		}
	})

	t.Run("DLQOrderedNewestFirst", func(t *testing.T) {
		e := newEnv(t, Options{})
		var ids []string
		for range 3 {
			_ = e.b.Enqueue(ctx, mk(t, "a", job.WithMaxRetries(0)))
			j := mustDequeue(t, e.b)
			_ = e.b.Nack(ctx, j, errors.New("x"), 0)
			ids = append(ids, j.ID)
			e.clock.Advance(time.Second)
		}
		dead, _ := e.b.ListDead(ctx, job.DefaultQueue, 0, 2)
		if len(dead) != 2 || dead[0].ID != ids[2] || dead[1].ID != ids[1] {
			t.Fatalf("page 1 = %v", dead)
		}
		dead, _ = e.b.ListDead(ctx, job.DefaultQueue, 2, 2)
		if len(dead) != 1 || dead[0].ID != ids[0] {
			t.Fatalf("page 2 = %v", dead)
		}
	})

	t.Run("TimeoutSurvivesStorage", func(t *testing.T) {
		e := newEnv(t, Options{})
		j := mk(t, "a", job.WithTimeout(90*time.Second))
		_ = e.b.Enqueue(ctx, j)
		if got := mustDequeue(t, e.b); got.Timeout != 90*time.Second {
			t.Fatalf("timeout = %v", got.Timeout)
		}
	})

	// ---- worker registry ------------------------------------------------------

	t.Run("WorkerRegistryLifecycle", func(t *testing.T) {
		e := newEnv(t, Options{})
		started := e.clock.Now().Add(-time.Hour)
		w1 := WorkerInfo{ID: "b-host", Hostname: "host", PID: 7, Queues: []string{"default"},
			Concurrency: 4, State: WorkerRunning, InFlight: 2, Processed: 10, Failed: 1, StartedAt: started}
		w2 := WorkerInfo{ID: "a-host", State: WorkerRunning}
		if err := e.b.RegisterWorker(ctx, w1, 15*time.Second); err != nil {
			t.Fatal(err)
		}
		if err := e.b.RegisterWorker(ctx, w2, 15*time.Second); err != nil {
			t.Fatal(err)
		}

		ws, err := e.b.ListWorkers(ctx)
		if err != nil || len(ws) != 2 || ws[0].ID != "a-host" || ws[1].ID != "b-host" {
			t.Fatalf("list = %+v, %v (want sorted by id)", ws, err)
		}
		got := ws[1]
		if got.PID != 7 || got.Processed != 10 || got.InFlight != 2 || !got.StartedAt.Equal(started) ||
			!got.LastSeen.Equal(e.clock.Now()) {
			t.Fatalf("record = %+v", got)
		}
		// The record key carries a real Redis TTL.
		if ttl := e.rdb.PTTL(ctx, e.b.workerKey("b-host")).Val(); ttl <= 0 || ttl > 15*time.Second {
			t.Fatalf("ttl = %v", ttl)
		}

		// Heartbeat updates in place.
		e.clock.Advance(5 * time.Second)
		w1.Processed, w1.State = 11, WorkerDraining
		_ = e.b.RegisterWorker(ctx, w1, 15*time.Second)
		ws, _ = e.b.ListWorkers(ctx)
		if ws[1].Processed != 11 || ws[1].State != WorkerDraining || len(ws) != 2 {
			t.Fatalf("after heartbeat: %+v", ws)
		}

		// w2 stops heartbeating: gone once its TTL passes; w1 is still fresh.
		e.clock.Advance(11 * time.Second) // w2 last seen 16s ago, w1 11s ago
		ws, _ = e.b.ListWorkers(ctx)
		if len(ws) != 1 || ws[0].ID != "b-host" {
			t.Fatalf("after w2 expiry: %+v", ws)
		}

		// Clean shutdown removes immediately.
		if err := e.b.DeregisterWorker(ctx, "b-host"); err != nil {
			t.Fatal(err)
		}
		if ws, _ = e.b.ListWorkers(ctx); len(ws) != 0 {
			t.Fatalf("after deregister: %+v", ws)
		}
		if n := e.rdb.Exists(ctx, e.b.workerKey("b-host")).Val(); n != 0 {
			t.Fatal("record key not deleted")
		}
	})

	t.Run("WorkerRegistryPrunesIndexOnHeartbeat", func(t *testing.T) {
		e := newEnv(t, Options{})
		_ = e.b.RegisterWorker(ctx, WorkerInfo{ID: "dead"}, time.Second)
		e.clock.Advance(time.Minute)
		_ = e.b.RegisterWorker(ctx, WorkerInfo{ID: "alive"}, time.Second)
		if ids := e.rdb.ZRange(ctx, e.b.workersKey(), 0, -1).Val(); len(ids) != 1 || ids[0] != "alive" {
			t.Fatalf("index = %v, stale entries should be pruned", ids)
		}
	})

	t.Run("WorkerRegistryRejectsBadInput", func(t *testing.T) {
		e := newEnv(t, Options{})
		if err := e.b.RegisterWorker(ctx, WorkerInfo{}, time.Second); err == nil {
			t.Fatal("empty id accepted")
		}
		if err := e.b.RegisterWorker(ctx, WorkerInfo{ID: "x"}, 0); err == nil {
			t.Fatal("zero ttl accepted")
		}
	})

	t.Run("QueuesListsKnownQueuesSorted", func(t *testing.T) {
		e := newEnv(t, Options{})
		if qs, _ := e.b.Queues(ctx); len(qs) != 0 {
			t.Fatalf("fresh broker queues = %v", qs)
		}
		_ = e.b.Enqueue(ctx, mk(t, "a", job.WithQueue("low")))
		_ = e.b.EnqueueIn(ctx, mk(t, "a", job.WithQueue("critical")), time.Hour)
		if qs, _ := e.b.Queues(ctx); fmt.Sprint(qs) != "[critical low]" {
			t.Fatalf("queues = %v", qs)
		}
	})
}
