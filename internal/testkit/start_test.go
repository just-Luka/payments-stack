package testkit

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRetryStart(t *testing.T) {
	pause := startRetryPause
	startRetryPause = time.Millisecond
	t.Cleanup(func() { startRetryPause = pause })

	errStart := errors.New("container is on its way out")

	t.Run("a start that works is called once", func(t *testing.T) {
		calls := 0
		err := retryStart(context.Background(), func() error { calls++; return nil })
		if err != nil || calls != 1 {
			t.Fatalf("got error %v after %d calls, want none after 1", err, calls)
		}
	})

	t.Run("a start that fails twice is tried a third time", func(t *testing.T) {
		calls := 0
		err := retryStart(context.Background(), func() error {
			calls++
			if calls < 3 {
				return errStart
			}
			return nil
		})
		if err != nil || calls != 3 {
			t.Fatalf("got error %v after %d calls, want none after 3", err, calls)
		}
	})

	t.Run("a start that never works gives its last error", func(t *testing.T) {
		calls := 0
		err := retryStart(context.Background(), func() error { calls++; return errStart })
		if !errors.Is(err, errStart) || calls != startAttempts {
			t.Fatalf("got error %v after %d calls, want the start error after %d", err, calls, startAttempts)
		}
	})

	t.Run("a cancelled context ends the tries", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		calls := 0
		err := retryStart(ctx, func() error { calls++; return errStart })
		if !errors.Is(err, errStart) || calls != 1 {
			t.Fatalf("got error %v after %d calls, want the start error after 1", err, calls)
		}
	})
}
