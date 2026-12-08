package queue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/ian-Wu2023/taskqueue/pkg/job"
)

// Options configures a RedisBroker. Zero values select the defaults.
type Options struct {
	// Prefix namespaces every key (default "tq"). Use distinct prefixes to
	// run several isolated systems on one Redis.
	Prefix string
	// VisibilityTimeout is how long a dequeued job stays leased before the
	// reaper assumes its worker died (default 30s). Workers holding a job
	// longer must call ExtendLease.
	VisibilityTimeout time.Duration
	// CompletedRetention is how long completed jobs remain readable via Get
	// (default 24h). Negative deletes them immediately on Ack.
	CompletedRetention time.Duration
	// PollInterval bounds Dequeue latency while queues are empty
	// (default 100ms). See Dequeue for why this polls.
	PollInterval time.Duration
	// OpTimeout caps each individual Redis round trip (default 5s).
	OpTimeout time.Duration
	// Now overrides the clock used for scores and timestamps (tests).
	Now func() time.Time
}

func (o *Options) setDefaults() {
	if o.Prefix == "" {
		o.Prefix = "tq"
	}
	if o.VisibilityTimeout <= 0 {
		o.VisibilityTimeout = 30 * time.Second
	}
	if o.CompletedRetention == 0 {
		o.CompletedRetention = 24 * time.Hour
	}
	if o.PollInterval <= 0 {
		o.PollInterval = 100 * time.Millisecond
	}
	if o.OpTimeout <= 0 {
		o.OpTimeout = 5 * time.Second
	}
	if o.Now == nil {
		o.Now = time.Now
	}
}

// RedisBroker implements Broker on a single Redis primary (standalone or
// Sentinel). It takes ownership of the client: Close closes it.
type RedisBroker struct {
	rdb  redis.UniversalClient
	opts Options
}

var _ Broker = (*RedisBroker)(nil)

// NewRedisBroker wraps an existing client.
func NewRedisBroker(rdb redis.UniversalClient, opts Options) *RedisBroker {
	opts.setDefaults()
	return &RedisBroker{rdb: rdb, opts: opts}
}

// ---- keys -------------------------------------------------------------------

func (b *RedisBroker) jobPrefix() string       { return b.opts.Prefix + ":job:" }
func (b *RedisBroker) jobKey(id string) string { return b.jobPrefix() + id }
func (b *RedisBroker) queuesKey() string       { return b.opts.Prefix + ":queues" }
func (b *RedisBroker) qkey(q, kind string) string {
	return b.opts.Prefix + ":queue:" + q + ":" + kind
}
func (b *RedisBroker) pendingKey(q string) string   { return b.qkey(q, "pending") }
func (b *RedisBroker) activeKey(q string) string    { return b.qkey(q, "active") }
func (b *RedisBroker) scheduledKey(q string) string { return b.qkey(q, "scheduled") }
func (b *RedisBroker) deadKey(q string) string      { return b.qkey(q, "dead") }

// ---- Producer -----------------------------------------------------------------

// Enqueue implements Producer.
func (b *RedisBroker) Enqueue(ctx context.Context, j *job.Job) error {
	if !j.ScheduledAt.IsZero() && j.ScheduledAt.After(b.opts.Now()) {
		return b.EnqueueAt(ctx, j, j.ScheduledAt)
	}
	return b.add(ctx, j, job.StatusPending, time.Time{})
}

// EnqueueAt implements Producer.
func (b *RedisBroker) EnqueueAt(ctx context.Context, j *job.Job, at time.Time) error {
	if !at.After(b.opts.Now()) {
		j.ScheduledAt = time.Time{}
		return b.add(ctx, j, job.StatusPending, time.Time{})
	}
	return b.add(ctx, j, job.StatusScheduled, at.UTC())
}

// EnqueueIn implements Producer.
func (b *RedisBroker) EnqueueIn(ctx context.Context, j *job.Job, delay time.Duration) error {
	return b.EnqueueAt(ctx, j, b.opts.Now().Add(delay))
}

func (b *RedisBroker) add(ctx context.Context, j *job.Job, st job.Status, at time.Time) error {
	if err := j.Validate(); err != nil {
		return fmt.Errorf("queue: enqueue: %w", err)
	}
	now := b.opts.Now().UTC()
	if j.CreatedAt.IsZero() {
		j.CreatedAt = now
	}
	j.Status, j.UpdatedAt, j.LeaseID = st, now, ""
	if !at.IsZero() {
		j.ScheduledAt = at
	}

	target := b.pendingKey(j.Queue)
	if st == job.StatusScheduled {
		target = b.scheduledKey(j.Queue)
	}
	args := append([]any{j.ID, j.Queue, string(st), at.UnixMilli()}, toHash(j)...)

	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	n, err := enqueueScript.Run(ctx, b.rdb,
		[]string{b.jobKey(j.ID), target, b.queuesKey()}, args...).Int()
	if err != nil {
		return fmt.Errorf("queue: enqueue %s: %w", j.ID, err)
	}
	if n == 0 {
		return fmt.Errorf("%w: %s", ErrDuplicate, j.ID)
	}
	return nil
}

// ---- Consumer -----------------------------------------------------------------

// Dequeue implements Consumer.
//
// Why poll instead of BLMOVE? Taking the job and recording its lease must be
// one atomic step: with BLMOVE followed by a separate ZADD, a worker that
// crashes between the two leaves a job in limbo that no reaper can see. Lua
// scripts cannot block, so Dequeue runs the atomic script and, when every
// queue is empty, sleeps PollInterval before trying again. A single script
// call also gives strict priority across several queues, which BLMOVE (one
// source key) cannot.
func (b *RedisBroker) Dequeue(ctx context.Context, wait time.Duration, queues ...string) (*job.Job, error) {
	if len(queues) == 0 {
		queues = []string{job.DefaultQueue}
	}
	keys := make([]string, 0, 2*len(queues))
	for _, q := range queues {
		keys = append(keys, b.pendingKey(q), b.activeKey(q))
	}

	deadline := time.Now().Add(wait)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err //nolint:wrapcheck // callers check context errors directly
		}
		j, err := b.tryDequeue(ctx, keys)
		if !errors.Is(err, ErrNoJob) {
			return j, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, ErrNoJob
		}
		t := time.NewTimer(min(b.opts.PollInterval, remaining))
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err() //nolint:wrapcheck // see above
		case <-t.C:
		}
	}
}

func (b *RedisBroker) tryDequeue(ctx context.Context, keys []string) (*job.Job, error) {
	now := b.opts.Now()
	lease := newLeaseID()
	// Detached from ctx: if the caller is cancelled while the script is in
	// flight, Redis may still lease the job but we would never see it, leaving
	// it stranded until its lease expired. A bounded, uncancellable call
	// avoids that.
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), b.opts.OpTimeout)
	defer cancel()
	res, err := dequeueScript.Run(opCtx, b.rdb, keys,
		b.jobPrefix(), now.Add(b.opts.VisibilityTimeout).UnixMilli(), lease, fmtTime(now)).Slice()
	if errors.Is(err, redis.Nil) {
		return nil, ErrNoJob
	}
	if err != nil {
		return nil, fmt.Errorf("queue: dequeue: %w", err)
	}
	j, err := fromHash(pairsToMap(res))
	if err != nil {
		return nil, err
	}
	return j, nil
}

// Ack implements Consumer.
func (b *RedisBroker) Ack(ctx context.Context, j *job.Job) error {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	now := b.opts.Now().UTC()
	retention := int64(b.opts.CompletedRetention / time.Second)
	if b.opts.CompletedRetention < 0 {
		retention = -1
	}
	n, err := ackScript.Run(ctx, b.rdb, []string{b.jobKey(j.ID), b.activeKey(j.Queue)},
		j.ID, j.LeaseID, fmtTime(now), retention).Int()
	if err != nil {
		return fmt.Errorf("queue: ack %s: %w", j.ID, err)
	}
	if n == 0 {
		return fmt.Errorf("%w: ack %s", ErrLeaseLost, j.ID)
	}
	j.Status, j.UpdatedAt, j.LeaseID = job.StatusCompleted, now, ""
	return nil
}

// Nack implements Consumer.
func (b *RedisBroker) Nack(ctx context.Context, j *job.Job, cause error, retryIn time.Duration) error {
	return b.fail(ctx, j, cause, max(retryIn, 0), false)
}

// MoveToDLQ implements Consumer.
func (b *RedisBroker) MoveToDLQ(ctx context.Context, j *job.Job, cause error) error {
	return b.fail(ctx, j, cause, 0, true)
}

func (b *RedisBroker) fail(ctx context.Context, j *job.Job, cause error, retryIn time.Duration, dead bool) error {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	now := b.opts.Now().UTC()
	retryAt := now.Add(retryIn)
	msg := "unknown error"
	if cause != nil {
		msg = cause.Error()
	}
	force := "0"
	if dead {
		force = "1"
	}
	res, err := failScript.Run(ctx, b.rdb,
		[]string{b.jobKey(j.ID), b.activeKey(j.Queue), b.scheduledKey(j.Queue), b.deadKey(j.Queue)},
		j.ID, j.LeaseID, msg, fmtTime(now), now.UnixMilli(), retryAt.UnixMilli(), fmtTime(retryAt), force,
	).Int64Slice()
	if err != nil {
		return fmt.Errorf("queue: fail %s: %w", j.ID, err)
	}
	switch res[0] {
	case 0:
		return fmt.Errorf("%w: fail %s", ErrLeaseLost, j.ID)
	case 1:
		j.Status, j.ScheduledAt = job.StatusRetrying, retryAt
	default:
		j.Status, j.FailedAt = job.StatusDead, now
	}
	j.RetryCount, j.LastError, j.UpdatedAt, j.LeaseID = int(res[1]), msg, now, ""
	return nil
}

// Requeue implements Consumer.
func (b *RedisBroker) Requeue(ctx context.Context, j *job.Job) error {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	now := b.opts.Now().UTC()
	n, err := requeueScript.Run(ctx, b.rdb,
		[]string{b.jobKey(j.ID), b.activeKey(j.Queue), b.pendingKey(j.Queue)},
		j.ID, j.LeaseID, fmtTime(now)).Int()
	if err != nil {
		return fmt.Errorf("queue: requeue %s: %w", j.ID, err)
	}
	if n == 0 {
		return fmt.Errorf("%w: requeue %s", ErrLeaseLost, j.ID)
	}
	j.Status, j.UpdatedAt, j.LeaseID = job.StatusPending, now, ""
	return nil
}

// ExtendLease implements Consumer.
func (b *RedisBroker) ExtendLease(ctx context.Context, j *job.Job, by time.Duration) error {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	n, err := extendScript.Run(ctx, b.rdb, []string{b.jobKey(j.ID), b.activeKey(j.Queue)},
		j.ID, j.LeaseID, b.opts.Now().Add(by).UnixMilli()).Int()
	if err != nil {
		return fmt.Errorf("queue: extend lease %s: %w", j.ID, err)
	}
	if n == 0 {
		return fmt.Errorf("%w: extend %s", ErrLeaseLost, j.ID)
	}
	return nil
}

// ---- Maintainer ---------------------------------------------------------------

// PromoteDue implements Maintainer.
func (b *RedisBroker) PromoteDue(ctx context.Context, now time.Time, limit int) (int, error) {
	return b.perQueue(ctx, limit, func(ctx context.Context, q string, left int) (int, error) {
		n, err := promoteScript.Run(ctx, b.rdb, []string{b.scheduledKey(q), b.pendingKey(q)},
			now.UnixMilli(), left, b.jobPrefix(), fmtTime(now)).Int()
		if err != nil {
			return 0, fmt.Errorf("queue: promote %s: %w", q, err)
		}
		return n, nil
	})
}

// RequeueExpired implements Maintainer.
func (b *RedisBroker) RequeueExpired(ctx context.Context, now time.Time, limit int) (int, error) {
	return b.perQueue(ctx, limit, func(ctx context.Context, q string, left int) (int, error) {
		n, err := reapScript.Run(ctx, b.rdb,
			[]string{b.activeKey(q), b.pendingKey(q), b.deadKey(q)},
			now.UnixMilli(), left, b.jobPrefix(), fmtTime(now), "lease expired: worker lost").Int()
		if err != nil {
			return 0, fmt.Errorf("queue: reap %s: %w", q, err)
		}
		return n, nil
	})
}

func (b *RedisBroker) perQueue(ctx context.Context, limit int,
	fn func(context.Context, string, int) (int, error),
) (int, error) {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	queues, err := b.rdb.SMembers(ctx, b.queuesKey()).Result()
	if err != nil {
		return 0, fmt.Errorf("queue: list queues: %w", err)
	}
	total := 0
	for _, q := range queues {
		if total >= limit {
			break
		}
		n, err := fn(ctx, q, limit-total)
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// ---- Inspector ----------------------------------------------------------------

// Get implements Inspector.
func (b *RedisBroker) Get(ctx context.Context, id string) (*job.Job, error) {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	m, err := b.rdb.HGetAll(ctx, b.jobKey(id)).Result()
	if err != nil {
		return nil, fmt.Errorf("queue: get %s: %w", id, err)
	}
	if len(m) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return fromHash(m)
}

// Stats implements Inspector.
func (b *RedisBroker) Stats(ctx context.Context, q string) (Stats, error) {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	pipe := b.rdb.Pipeline()
	pending := pipe.LLen(ctx, b.pendingKey(q))
	active := pipe.ZCard(ctx, b.activeKey(q))
	sched := pipe.ZCard(ctx, b.scheduledKey(q))
	dead := pipe.ZCard(ctx, b.deadKey(q))
	if _, err := pipe.Exec(ctx); err != nil {
		return Stats{}, fmt.Errorf("queue: stats %s: %w", q, err)
	}
	return Stats{Queue: q, Pending: pending.Val(), Active: active.Val(),
		Scheduled: sched.Val(), Dead: dead.Val()}, nil
}

// ListDead implements Inspector.
func (b *RedisBroker) ListDead(ctx context.Context, q string, offset, limit int) ([]*job.Job, error) {
	if limit <= 0 {
		return nil, nil
	}
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	ids, err := b.rdb.ZRevRange(ctx, b.deadKey(q), int64(offset), int64(offset+limit-1)).Result()
	if err != nil {
		return nil, fmt.Errorf("queue: list dead %s: %w", q, err)
	}
	pipe := b.rdb.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		cmds[i] = pipe.HGetAll(ctx, b.jobKey(id))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("queue: list dead %s: %w", q, err)
	}
	out := make([]*job.Job, 0, len(ids))
	for _, c := range cmds {
		if len(c.Val()) == 0 {
			continue
		}
		j, err := fromHash(c.Val())
		if err != nil {
			return nil, err
		}
		out = append(out, j)
	}
	return out, nil
}

// RetryDead implements Inspector.
func (b *RedisBroker) RetryDead(ctx context.Context, id string) error {
	j, err := b.Get(ctx, id)
	if err != nil {
		return err
	}
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	n, err := retryDeadScript.Run(ctx, b.rdb,
		[]string{b.jobKey(id), b.deadKey(j.Queue), b.pendingKey(j.Queue)},
		id, fmtTime(b.opts.Now().UTC())).Int()
	if err != nil {
		return fmt.Errorf("queue: retry dead %s: %w", id, err)
	}
	if n == 0 {
		return fmt.Errorf("%w: %s is not dead", ErrNotFound, id)
	}
	return nil
}

// ---- lifecycle ----------------------------------------------------------------

// Ping implements Broker.
func (b *RedisBroker) Ping(ctx context.Context) error {
	if err := b.rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("queue: ping: %w", err)
	}
	return nil
}

// Close implements Broker.
func (b *RedisBroker) Close() error {
	if err := b.rdb.Close(); err != nil {
		return fmt.Errorf("queue: close: %w", err)
	}
	return nil
}

func (b *RedisBroker) opCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, b.opts.OpTimeout)
}

// ---- encoding -----------------------------------------------------------------

func toHash(j *job.Job) []any {
	return []any{
		"id", j.ID,
		"type", j.Type,
		"queue", j.Queue,
		"payload", string(j.Payload),
		"status", string(j.Status),
		"max_retries", j.MaxRetries,
		"retry_count", j.RetryCount,
		"scheduled_at", fmtTime(j.ScheduledAt),
		"created_at", fmtTime(j.CreatedAt),
		"updated_at", fmtTime(j.UpdatedAt),
		"last_error", j.LastError,
		"failed_at", fmtTime(j.FailedAt),
		"timeout_ms", j.Timeout.Milliseconds(),
	}
}

func fromHash(m map[string]string) (*job.Job, error) {
	var err error
	atoi := func(s string) int {
		if s == "" {
			return 0
		}
		n, e := strconv.Atoi(s)
		if e != nil && err == nil {
			err = fmt.Errorf("queue: corrupt job %s: %w", m["id"], e)
		}
		return n
	}
	parse := func(s string) time.Time {
		if s == "" {
			return time.Time{}
		}
		t, e := time.Parse(time.RFC3339Nano, s)
		if e != nil && err == nil {
			err = fmt.Errorf("queue: corrupt job %s: %w", m["id"], e)
		}
		return t
	}
	j := &job.Job{
		ID:          m["id"],
		Type:        m["type"],
		Queue:       m["queue"],
		Status:      job.Status(m["status"]),
		MaxRetries:  atoi(m["max_retries"]),
		RetryCount:  atoi(m["retry_count"]),
		ScheduledAt: parse(m["scheduled_at"]),
		CreatedAt:   parse(m["created_at"]),
		UpdatedAt:   parse(m["updated_at"]),
		LastError:   m["last_error"],
		FailedAt:    parse(m["failed_at"]),
		Timeout:     time.Duration(atoi(m["timeout_ms"])) * time.Millisecond,
		LeaseID:     m["lease_id"],
	}
	if p := m["payload"]; p != "" {
		j.Payload = []byte(p)
	}
	if err != nil {
		return nil, err
	}
	return j, nil
}

func pairsToMap(flat []any) map[string]string {
	m := make(map[string]string, len(flat)/2)
	for i := 0; i+1 < len(flat); i += 2 {
		k, _ := flat[i].(string)
		v, _ := flat[i+1].(string)
		m[k] = v
	}
	return m
}

func fmtTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func newLeaseID() string {
	var b [12]byte
	_, _ = rand.Read(b[:]) // crypto/rand.Read never fails on supported platforms
	return hex.EncodeToString(b[:])
}
