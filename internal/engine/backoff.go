package engine

import "time"

// BackoffDelay computes the exponential backoff for a 1-based attempt that
// just failed: base * 2^(attempt-1), capped at max.
//
//	BackoffDelay(250*time.Millisecond, 10*time.Second, 1) = 250ms
//	BackoffDelay(250*time.Millisecond, 10*time.Second, 3) = 1s
func BackoffDelay(base, max time.Duration, attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := base
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= max || d <= 0 { // overflow guard
			return max
		}
	}
	if d > max {
		return max
	}
	return d
}
