package worker

import (
	"math"
	"math/rand/v2"
	"time"
)

// RetryPolicy decides how long a failed job waits before its next attempt.
// retryCount is the job's RetryCount *before* this failure is recorded, so
// the first retry is computed with retryCount = 0.
type RetryPolicy interface {
	Backoff(retryCount int) time.Duration
}

// ExponentialBackoff computes
//
//	delay = min(Base * 2^retryCount, Max) + jitter,  jitter ∈ [0, Jitter * that)
//
// The jitter is additive and proportional, so jobs that failed together
// (e.g. a downstream outage) spread out instead of retrying in lockstep and
// knocking the recovering dependency over again. It is added after the cap,
// so retries that have reached Max still spread out; the longest possible
// delay is Max * (1 + Jitter).
type ExponentialBackoff struct {
	Base   time.Duration // delay before the first retry (before jitter)
	Max    time.Duration // cap on the exponential term; 0 = uncapped
	Jitter float64       // random fraction added, e.g. 0.5 = up to +50%; 0 = none

	// rand returns a float in [0, 1); nil uses math/rand/v2. Tests override it.
	rand func() float64
}

// DefaultRetryPolicy: 1s, 2s, 4s, 8s … capped at 10m, each plus up to 50%.
var DefaultRetryPolicy RetryPolicy = ExponentialBackoff{
	Base:   time.Second,
	Max:    10 * time.Minute,
	Jitter: 0.5,
}

// Backoff implements RetryPolicy.
func (b ExponentialBackoff) Backoff(retryCount int) time.Duration {
	retryCount = max(retryCount, 0)
	d := float64(b.Base) * math.Pow(2, float64(retryCount)) // +Inf on overflow, never wraps
	if b.Max > 0 && d > float64(b.Max) {
		d = float64(b.Max)
	}
	if d > math.MaxInt64/2 { // uncapped and huge: keep room for jitter
		d = math.MaxInt64 / 2
	}
	if b.Jitter > 0 && d > 0 {
		r := b.rand
		if r == nil {
			r = rand.Float64 //nolint:gosec // jitter, not security-sensitive
		}
		d += r() * b.Jitter * d
	}
	return time.Duration(d)
}

// ConstantBackoff waits the same delay before every retry.
type ConstantBackoff time.Duration

// Backoff implements RetryPolicy.
func (c ConstantBackoff) Backoff(int) time.Duration { return time.Duration(c) }
