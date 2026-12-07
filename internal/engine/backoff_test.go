package engine

import (
	"testing"
	"time"
)

func TestBackoffDelay(t *testing.T) {
	const base = 100 * time.Millisecond
	const max = 2 * time.Second

	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{1, 100 * time.Millisecond},
		{2, 200 * time.Millisecond},
		{3, 400 * time.Millisecond},
		{4, 800 * time.Millisecond},
		{5, 1600 * time.Millisecond},
		{6, 2 * time.Second}, // capped
		{10, 2 * time.Second},
		{0, 100 * time.Millisecond}, // clamped to attempt 1
		{-3, 100 * time.Millisecond},
	}
	for _, tc := range cases {
		if got := BackoffDelay(base, max, tc.attempt); got != tc.want {
			t.Errorf("BackoffDelay(base=%v, max=%v, attempt=%d) = %v, want %v", base, max, tc.attempt, got, tc.want)
		}
	}
}

func TestBackoffDelayOverflowGuard(t *testing.T) {
	// attempt so large that base*2^n overflows int64 — must cap, not wrap negative.
	got := BackoffDelay(time.Millisecond, time.Hour, 200)
	if got != time.Hour {
		t.Errorf("overflow attempt: got %v, want cap %v", got, time.Hour)
	}
}
