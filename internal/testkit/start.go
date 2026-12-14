package testkit

import (
	"context"
	"time"
)

// startAttempts is how often the start of a container is tried.
//
// The packages run one after the other, and the container library keeps one
// clean-up container for all of them. When one package ends just as the next
// begins, that container can be on its way out, and the start fails with
// "unexpected container status". A later try finds a new one.
const startAttempts = 3

// startRetryPause is the wait between two tries. A variable, so that the
// unit test does not have to wait.
var startRetryPause = 2 * time.Second

// retryStart calls start until it works, at most startAttempts times, and
// gives the last error. start has to leave nothing behind when it fails.
func retryStart(ctx context.Context, start func() error) error {
	var err error
	for attempt := 1; attempt <= startAttempts; attempt++ {
		if err = start(); err == nil {
			return nil
		}
		if attempt == startAttempts {
			break
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(startRetryPause):
		}
	}
	return err
}
