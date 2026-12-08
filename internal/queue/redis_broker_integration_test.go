//go:build integration

package queue

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"

	"github.com/redis/go-redis/v9"
)

// newRealRedisEnv runs against REDIS_ADDR (default localhost:6379, as
// started by `make up`). Each test gets a unique key prefix and cleans up
// after itself, so it is safe to run against a shared dev instance.
func newRealRedisEnv(t *testing.T, opts Options) brokerEnv {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis at %s unreachable (run `make up`): %v", addr, err)
	}
	var b [6]byte
	_, _ = rand.Read(b[:])
	opts.Prefix = "tqtest:" + hex.EncodeToString(b[:])

	clock := newFakeClock()
	if opts.Now == nil {
		opts.Now = clock.Now
	}
	t.Cleanup(func() {
		iter := rdb.Scan(ctx, 0, opts.Prefix+":*", 500).Iterator()
		for key := range iter.Vals(ctx) {
			rdb.Del(ctx, key)
		}
		_ = rdb.Close()
	})
	return brokerEnv{b: NewRedisBroker(rdb, opts), rdb: rdb, clock: clock}
}

func TestRedisBroker_RealRedis(t *testing.T) {
	runBrokerSuite(t, newRealRedisEnv)
}
