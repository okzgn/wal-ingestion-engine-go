// Package backoff holds the saturating exponential-backoff arithmetic shared by
// the delivery retries, the WAL reopen loop and the spool handoff retries.
package backoff

import (
	"math/rand/v2"
	"time"
)

// Next doubles d without overflowing and caps it at max. Non-positive inputs
// yield zero, so a caller can never schedule a negative or overflowing wait.
func Next(d, max time.Duration) time.Duration {
	if d <= 0 || max <= 0 {
		return 0
	}
	if d >= max {
		return max
	}
	if d > max/2 {
		return max
	}
	return d * 2
}

// Delay returns the delay before retry number attempt (1-based): exponential
// from base, capped at max, with equal jitter in [d/2, d]. Non-positive
// durations yield zero; attempt <= 1 uses the first step.
func Delay(attempt int, base, max time.Duration) time.Duration {
	if base <= 0 || max <= 0 {
		return 0
	}
	d := base
	if d > max {
		d = max
	}
	for i := 1; i < attempt; i++ {
		if d >= max {
			break
		}
		d = Next(d, max)
	}
	if d <= 0 {
		return 0
	}
	half := d / 2
	// rand.N is uniform in [0, d-half]. half + that is uniform in
	// [d/2, d]; d-half+1 cannot overflow for a positive duration.
	return half + rand.N(d-half+1) //nolint:gosec // #nosec G404 -- jitter only spreads retries; it need not be unpredictable
}
