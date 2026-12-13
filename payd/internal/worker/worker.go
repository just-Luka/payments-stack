// Package worker holds the loops that run next to the API: the saga
// runner, the outbox relay and the gauge refresher.
//
// Every loop has the same two ways to end. Closing stop is the gentle
// one: the loop takes no new work, and the step in flight may finish
// within the loop's grace time. Cancelling ctx is the hard one: the step
// in flight is abandoned at once. Either way Run returns only when the
// loop's goroutines have ended.
package worker

import (
	"context"
	"math/rand/v2"
	"time"
)

const (
	defaultIdleSleep  = 200 * time.Millisecond
	defaultMinBackoff = 200 * time.Millisecond
	defaultMaxBackoff = 5 * time.Second
)

// workContext returns the context that work in flight runs under: it ends
// when ctx ends, or grace after stop was closed, whichever comes first.
func workContext(ctx context.Context, stop <-chan struct{}, grace time.Duration) (context.Context, context.CancelFunc) {
	work, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-work.Done():
			return
		case <-stop:
		}
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case <-work.Done():
		case <-timer.C:
			cancel()
		}
	}()
	return work, cancel
}

// stopped reports whether stop was closed.
func stopped(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// sleep waits for d. It returns false if stop was closed or ctx ended
// first.
func sleep(ctx context.Context, stop <-chan struct{}, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-stop:
		return false
	case <-ctx.Done():
		return false
	}
}

// nextPause doubles the pause after a failure, between lowest and highest.
func nextPause(current, lowest, highest time.Duration) time.Duration {
	if current <= 0 {
		return lowest
	}
	return min(2*current, highest)
}

// spread returns d changed by up to the given share in either direction,
// so that loops which started together do not stay in step.
func spread(d time.Duration, share float64) time.Duration {
	return time.Duration(float64(d) * (1 - share + 2*share*rand.Float64()))
}
