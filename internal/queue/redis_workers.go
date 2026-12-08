package queue

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Worker registry layout:
//
//	P:worker:{id}   string  JSON WorkerInfo, with a TTL (PX)
//	P:workers       zset    worker IDs, score = record expiry (ms)
//
// The TTL key is the source of truth: if a worker dies its record simply
// expires. The zset is an index so ListWorkers never has to SCAN the
// keyspace (which also holds every job hash); stale entries are pruned on
// every heartbeat and skipped on read.

func (b *RedisBroker) workerKey(id string) string { return b.opts.Prefix + ":worker:" + id }
func (b *RedisBroker) workersKey() string         { return b.opts.Prefix + ":workers" }

// RegisterWorker implements WorkerRegistry.
func (b *RedisBroker) RegisterWorker(ctx context.Context, info WorkerInfo, ttl time.Duration) error {
	if info.ID == "" {
		return fmt.Errorf("queue: register worker: empty id")
	}
	if ttl <= 0 {
		return fmt.Errorf("queue: register worker %s: ttl must be positive", info.ID)
	}
	now := b.opts.Now().UTC()
	info.LastSeen = now
	data, err := json.Marshal(info)
	if err != nil {
		return fmt.Errorf("queue: register worker %s: %w", info.ID, err)
	}
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	_, err = b.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Set(ctx, b.workerKey(info.ID), data, ttl)
		p.ZAdd(ctx, b.workersKey(), redis.Z{Score: float64(now.Add(ttl).UnixMilli()), Member: info.ID})
		p.ZRemRangeByScore(ctx, b.workersKey(), "-inf", "("+strconv.FormatInt(now.UnixMilli(), 10))
		return nil
	})
	if err != nil {
		return fmt.Errorf("queue: register worker %s: %w", info.ID, err)
	}
	return nil
}

// DeregisterWorker implements WorkerRegistry.
func (b *RedisBroker) DeregisterWorker(ctx context.Context, id string) error {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	_, err := b.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.Del(ctx, b.workerKey(id))
		p.ZRem(ctx, b.workersKey(), id)
		return nil
	})
	if err != nil {
		return fmt.Errorf("queue: deregister worker %s: %w", id, err)
	}
	return nil
}

// ListWorkers implements WorkerRegistry.
func (b *RedisBroker) ListWorkers(ctx context.Context) ([]WorkerInfo, error) {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	now := strconv.FormatInt(b.opts.Now().UnixMilli(), 10)
	ids, err := b.rdb.ZRangeByScore(ctx, b.workersKey(), &redis.ZRangeBy{Min: now, Max: "+inf"}).Result()
	if err != nil {
		return nil, fmt.Errorf("queue: list workers: %w", err)
	}
	if len(ids) == 0 {
		return []WorkerInfo{}, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = b.workerKey(id)
	}
	vals, err := b.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, fmt.Errorf("queue: list workers: %w", err)
	}
	out := make([]WorkerInfo, 0, len(vals))
	for _, v := range vals {
		s, ok := v.(string)
		if !ok { // key expired between ZRANGE and MGET
			continue
		}
		var w WorkerInfo
		if err := json.Unmarshal([]byte(s), &w); err != nil {
			return nil, fmt.Errorf("queue: list workers: corrupt record: %w", err)
		}
		out = append(out, w)
	}
	slices.SortFunc(out, func(a, b WorkerInfo) int { return cmp.Compare(a.ID, b.ID) })
	return out, nil
}

// Queues implements Inspector.
func (b *RedisBroker) Queues(ctx context.Context) ([]string, error) {
	ctx, cancel := b.opCtx(ctx)
	defer cancel()
	qs, err := b.rdb.SMembers(ctx, b.queuesKey()).Result()
	if err != nil {
		return nil, fmt.Errorf("queue: list queues: %w", err)
	}
	slices.Sort(qs)
	return qs, nil
}
