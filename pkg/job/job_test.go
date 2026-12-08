package job

import (
	"errors"
	"testing"
	"time"
)

func TestNew_Defaults(t *testing.T) {
	j, err := New("email.send", map[string]string{"to": "a@b.c"})
	if err != nil {
		t.Fatal(err)
	}
	if j.ID == "" || j.Queue != DefaultQueue || j.MaxRetries != DefaultMaxRetries {
		t.Fatalf("unexpected defaults: %+v", j)
	}
	if j.Status != StatusPending {
		t.Fatalf("status = %s, want pending", j.Status)
	}
	var got map[string]string
	if err := j.Decode(&got); err != nil || got["to"] != "a@b.c" {
		t.Fatalf("decode = %v, %v", got, err)
	}
}

func TestNew_DelayedIsScheduled(t *testing.T) {
	j, err := New("report", nil, WithDelay(time.Minute), WithQueue("low"))
	if err != nil {
		t.Fatal(err)
	}
	if j.Status != StatusScheduled || j.Queue != "low" {
		t.Fatalf("got status=%s queue=%s", j.Status, j.Queue)
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name string
		mut  func(*Job)
		want error
	}{
		{"missing type", func(j *Job) { j.Type = "" }, ErrMissingType},
		{"missing id", func(j *Job) { j.ID = "" }, ErrMissingID},
		{"missing queue", func(j *Job) { j.Queue = "" }, ErrMissingQ},
		{"negative retries", func(j *Job) { j.MaxRetries = -1 }, ErrBadRetries},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			j, _ := New("x", nil)
			tt.mut(j)
			if err := j.Validate(); !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestCanRetry(t *testing.T) {
	j := &Job{MaxRetries: 2}
	for i, want := range []bool{true, true, false} {
		j.RetryCount = i
		if j.CanRetry() != want {
			t.Fatalf("RetryCount=%d: CanRetry=%v, want %v", i, !want, want)
		}
	}
}
