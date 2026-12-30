package backoff

import (
	"testing"
	"time"
)

func TestDelay_IsBoundedAndGrows(t *testing.T) {
	const base, limit = 100 * time.Millisecond, time.Second
	for attempt := 1; attempt <= 12; attempt++ {
		step := min(base<<(attempt-1), limit)
		for range 50 {
			if d := Delay(attempt, base, limit); d < step/2 || d > step {
				t.Fatalf("attempt %d: delay %s outside [%s, %s]", attempt, d, step/2, step)
			}
		}
	}
}

func TestDelay_BoundsAndSaturation(t *testing.T) {
	if got := Delay(1, time.Nanosecond, time.Nanosecond); got < 0 || got > time.Nanosecond {
		t.Fatalf("1ns delay = %v", got)
	}
	if got := Delay(1000000, 1, time.Duration(1<<63-1)); got < 0 {
		t.Fatalf("huge attempt must not overflow: %v", got)
	}
	if got := Delay(0, 0, 0); got != 0 {
		t.Fatalf("non-positive durations = %v", got)
	}
	if got := Delay(2, 10*time.Second, time.Second); got < 500*time.Millisecond || got > time.Second {
		t.Fatalf("base above max = %v", got)
	}
	if got := Next(time.Duration(1<<62), time.Duration(1<<63-1)); got < 0 || got != time.Duration(1<<63-1) {
		t.Fatalf("Next overflow = %v", got)
	}
}
