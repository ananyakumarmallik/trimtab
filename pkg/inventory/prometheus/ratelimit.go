package prometheus

import (
	"context"
	"sync"
	"time"
)

// rateLimiter enforces a smooth per-second request ceiling using Go stdlib only.
// A nil rateLimiter permits unlimited request rate.
type rateLimiter struct {
	mu          sync.Mutex
	interval    time.Duration
	nextAllowed time.Time
}

func newRateLimiter(rps float64) *rateLimiter {
	if rps <= 0 {
		return nil
	}
	interval := time.Duration(float64(time.Second) / rps)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	return &rateLimiter{interval: interval}
}

func (l *rateLimiter) Wait(ctx context.Context) error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	now := time.Now()
	wait := time.Duration(0)
	if l.nextAllowed.After(now) {
		wait = l.nextAllowed.Sub(now)
		l.nextAllowed = l.nextAllowed.Add(l.interval)
	} else {
		l.nextAllowed = now.Add(l.interval)
	}
	l.mu.Unlock()

	if wait <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
