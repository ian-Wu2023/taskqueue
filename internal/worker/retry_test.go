package worker

import (
	"testing"
	"time"
)

func TestExponentialBackoff_Formula(t *testing.T) {
	const base = 100 * time.Millisecond
	lo := ExponentialBackoff{Base: base, Jitter: 0.5, rand: func() float64 { return 0 }}
	hi := ExponentialBackoff{Base: base, Jitter: 0.5, rand: func() float64 { return 0.999999 }}

	for retryCount, want := range []time.Duration{
		100 * time.Millisecond, // base * 2^0
		200 * time.Millisecond, // base * 2^1
		400 * time.Millisecond,
		800 * time.Millisecond,
		1600 * time.Millisecond,
	} {
		if got := lo.Backoff(retryCount); got != want {
			t.Errorf("retryCount=%d, jitter=0: got %v, want %v", retryCount, got, want)
		}
		// Max jitter adds just under 50%.
		if got, ceil := hi.Backoff(retryCount), want+want/2; got < want || got >= ceil {
			t.Errorf("retryCount=%d, jitter=max: got %v, want [%v, %v)", retryCount, got, want, ceil)
		}
	}
}

func TestExponentialBackoff_JitterSpreadsRetries(t *testing.T) {
	b := ExponentialBackoff{Base: time.Second, Jitter: 0.5}
	seen := map[time.Duration]bool{}
	for range 200 {
		d := b.Backoff(3) // 8s + [0, 4s)
		if d < 8*time.Second || d >= 12*time.Second {
			t.Fatalf("delay %v outside [8s, 12s)", d)
		}
		seen[d] = true
	}
	if len(seen) < 150 {
		t.Fatalf("only %d distinct delays in 200 samples: jitter is not spreading retries", len(seen))
	}
}

func TestExponentialBackoff_CapAndOverflow(t *testing.T) {
	capped := ExponentialBackoff{Base: time.Second, Max: time.Minute, Jitter: 0.5}
	for _, n := range []int{6, 7, 30, 64, 1 << 20} {
		if d := capped.Backoff(n); d < time.Minute || d >= 90*time.Second {
			t.Fatalf("retryCount=%d: %v not in [Max, 1.5*Max)", n, d)
		}
	}
	uncapped := ExponentialBackoff{Base: time.Second, Jitter: 0.5}
	if d := uncapped.Backoff(10_000); d <= 0 {
		t.Fatalf("uncapped huge retryCount overflowed to %v", d)
	}
}

func TestExponentialBackoff_EdgeCases(t *testing.T) {
	b := ExponentialBackoff{Base: time.Second}
	if d := b.Backoff(-5); d != time.Second {
		t.Fatalf("negative retryCount: %v, want base", d)
	}
	if d := (ExponentialBackoff{Jitter: 0.5}).Backoff(3); d != 0 {
		t.Fatalf("zero base: %v, want 0", d)
	}
	if d := ConstantBackoff(7 * time.Second).Backoff(99); d != 7*time.Second {
		t.Fatalf("constant: %v", d)
	}
}
