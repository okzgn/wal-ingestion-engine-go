package backoff

import (
	"testing"
	"time"
)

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
