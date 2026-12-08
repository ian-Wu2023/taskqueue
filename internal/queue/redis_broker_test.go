package queue

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newMiniredisEnv gives each test its own in-process Redis.
func newMiniredisEnv(t *testing.T, opts Options) brokerEnv {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	clock := newFakeClock()
	if opts.Now == nil {
		opts.Now = clock.Now
	}
	b := NewRedisBroker(rdb, opts)
	t.Cleanup(func() { _ = b.Close() })
	return brokerEnv{b: b, rdb: rdb, clock: clock}
}

func TestRedisBroker_Miniredis(t *testing.T) {
	runBrokerSuite(t, newMiniredisEnv)
}

func TestFromHash_RoundTrip(t *testing.T) {
	in := map[string]string{
		"id": "1", "type": "t", "queue": "q", "payload": `{"a":1}`, "status": "pending",
		"max_retries": "3", "retry_count": "1", "scheduled_at": "",
		"created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:01.5Z",
		"last_error": "e", "lease_id": "L",
	}
	j, err := fromHash(in)
	if err != nil {
		t.Fatal(err)
	}
	if j.MaxRetries != 3 || j.RetryCount != 1 || !j.ScheduledAt.IsZero() || j.LeaseID != "L" ||
		j.UpdatedAt.Nanosecond() != 5e8 {
		t.Fatalf("decoded %+v", j)
	}
	in["retry_count"] = "nope"
	if _, err := fromHash(in); err == nil {
		t.Fatal("expected error for corrupt retry_count")
	}
}
