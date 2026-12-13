package worker_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/worker"
)

// noLeak fails the test if a goroutine of the worker package is still
// alive when the test ends. It reads the stacks of all goroutines; this
// test package is not part of the worker package, so its own goroutines do
// not count.
func noLeak(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		deadline := time.Now().Add(2 * time.Second)
		for {
			left := workerGoroutines()
			if len(left) == 0 {
				return
			}
			if time.Now().After(deadline) {
				t.Errorf("%d goroutine(s) of the worker package are still running:\n%s", len(left), strings.Join(left, "\n\n"))
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

func workerGoroutines() []string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	var left []string
	for _, stack := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(stack, "payd/internal/worker.") {
			left = append(left, stack)
		}
	}
	return left
}

// started runs a loop and returns a function that waits for its end.
func started(ctx context.Context, t *testing.T, run func(ctx context.Context, stop <-chan struct{}) error, stop <-chan struct{}) (wait func(limit time.Duration)) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- run(ctx, stop) }()
	return func(limit time.Duration) {
		t.Helper()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(limit):
			t.Fatalf("Run did not return within %s", limit)
		}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("never happened: %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// --- the saga runner ---------------------------------------------------------

// sagaFunc is a saga whose every step the test writes.
type sagaFunc func(ctx context.Context) (app.Advance, error)

func (f sagaFunc) AdvancePayment(ctx context.Context) (app.Advance, error) { return f(ctx) }

func newRunner(t *testing.T, cfg worker.RunnerConfig) *worker.Runner {
	t.Helper()
	if cfg.Grace == 0 {
		cfg.Grace = time.Second
	}
	if cfg.IdleSleep == 0 {
		cfg.IdleSleep = 10 * time.Millisecond
	}
	r, err := worker.NewRunner(cfg)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	return r
}

func TestRunnerChecksItsConfig(t *testing.T) {
	if _, err := worker.NewRunner(worker.RunnerConfig{Grace: time.Second}); err == nil {
		t.Error("a runner without a saga was accepted")
	}
	if _, err := worker.NewRunner(worker.RunnerConfig{Saga: sagaFunc(nil)}); err == nil {
		t.Error("a runner without a grace time was accepted")
	}
}

// While payments are due the workers take one after the other without a
// pause, as many at once as there are workers.
func TestRunnerWorksThroughWhatIsDueWithAllWorkers(t *testing.T) {
	noLeak(t)
	const due, workers = 200, 4
	var left atomic.Int64
	left.Store(due)
	var running, most atomic.Int64
	saga := sagaFunc(func(context.Context) (app.Advance, error) {
		if left.Add(-1) < 0 {
			return app.Advance{}, nil
		}
		now := running.Add(1)
		for {
			seen := most.Load()
			if now <= seen || most.CompareAndSwap(seen, now) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		running.Add(-1)
		return app.Advance{Claimed: true}, nil
	})
	stop := make(chan struct{})
	begun := time.Now()
	wait := started(context.Background(), t, newRunner(t, worker.RunnerConfig{Saga: saga, Workers: workers, IdleSleep: time.Hour}).Run, stop)
	eventually(t, "all payments advanced", func() bool { return left.Load() <= 0 })
	// One worker alone would need 200 steps of a millisecond each, and an
	// idle pause between them would take hours.
	if took := time.Since(begun); took > 2*time.Second {
		t.Errorf("200 steps took %s", took)
	}
	close(stop)
	wait(time.Second)
	if got := most.Load(); got < 2 || got > workers {
		t.Errorf("at most %d steps ran at once; want more than one and at most %d", got, workers)
	}
}

// A worker that finds nothing due pauses before it asks again.
func TestRunnerPausesWhenNothingIsDue(t *testing.T) {
	noLeak(t)
	var calls atomic.Int64
	saga := sagaFunc(func(context.Context) (app.Advance, error) {
		calls.Add(1)
		return app.Advance{}, nil
	})
	stop := make(chan struct{})
	wait := started(context.Background(), t, newRunner(t, worker.RunnerConfig{Saga: saga, Workers: 2, IdleSleep: 50 * time.Millisecond}).Run, stop)
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wait(time.Second)
	// Two workers, a pause of 25 to 75 ms each: between 8 and 26 questions
	// in 300 ms. Without a pause there would be many thousands.
	if got := calls.Load(); got < 4 || got > 40 {
		t.Errorf("%d questions in 300 ms", got)
	}
}

// A database that is down is asked again with a growing pause, and work
// goes on when it is back.
func TestRunnerBacksOffWhileTheDatabaseIsDownAndRecovers(t *testing.T) {
	noLeak(t)
	var calls atomic.Int64
	var down atomic.Bool
	down.Store(true)
	var advanced atomic.Int64
	saga := sagaFunc(func(context.Context) (app.Advance, error) {
		calls.Add(1)
		if down.Load() {
			return app.Advance{}, app.ErrUnavailable
		}
		advanced.Add(1)
		return app.Advance{}, nil
	})
	stop := make(chan struct{})
	wait := started(context.Background(), t, newRunner(t, worker.RunnerConfig{
		Saga: saga, Workers: 1, BackoffMin: 20 * time.Millisecond, BackoffMax: 80 * time.Millisecond,
	}).Run, stop)
	time.Sleep(400 * time.Millisecond)
	// Pauses of 20, 40, 80, 80, ... ms: about 7 tries. Without a pause
	// there would be many thousands.
	if got := calls.Load(); got < 3 || got > 15 {
		t.Errorf("%d tries in 400 ms of a database that is down", got)
	}
	down.Store(false)
	eventually(t, "work goes on", func() bool { return advanced.Load() > 0 })
	close(stop)
	wait(time.Second)
}

// A claim that another worker took over is no failure, and neither is a
// claim that this worker was too slow to use: no pause.
func TestRunnerDoesNotPauseAfterAClaimThatIsGone(t *testing.T) {
	for _, gone := range []error{app.ErrClaimLost, app.ErrClaimExpiring} {
		t.Run(gone.Error(), func(t *testing.T) {
			noLeak(t)
			var calls atomic.Int64
			saga := sagaFunc(func(context.Context) (app.Advance, error) {
				if calls.Add(1) <= 50 {
					return app.Advance{Claimed: true}, fmt.Errorf("payment 1: %w", gone)
				}
				return app.Advance{}, nil
			})
			stop := make(chan struct{})
			begun := time.Now()
			wait := started(context.Background(), t, newRunner(t, worker.RunnerConfig{Saga: saga, Workers: 1, BackoffMin: time.Second}).Run, stop)
			eventually(t, "fifty claims that were gone passed", func() bool { return calls.Load() > 50 })
			if took := time.Since(begun); took > 900*time.Millisecond {
				t.Errorf("fifty such claims took %s: the runner paused", took)
			}
			close(stop)
			wait(time.Second)
		})
	}
}

// The shutdown rule: after stop a worker claims nothing new, and the step
// it is in may finish, with a context that is still alive.
func TestRunnerLetsAStepInFlightFinishAfterStop(t *testing.T) {
	noLeak(t)
	var calls atomic.Int64
	inStep := make(chan struct{})
	finish := make(chan struct{})
	var ctxErrAtEnd error
	saga := sagaFunc(func(ctx context.Context) (app.Advance, error) {
		if calls.Add(1) > 1 {
			return app.Advance{}, nil
		}
		close(inStep)
		<-finish // the call to the gateway
		ctxErrAtEnd = ctx.Err()
		return app.Advance{Claimed: true}, nil
	})
	stop := make(chan struct{})
	done := make(chan struct{})
	runner := newRunner(t, worker.RunnerConfig{Saga: saga, Workers: 1, Grace: 5 * time.Second})
	go func() {
		defer close(done)
		_ = runner.Run(context.Background(), stop)
	}()

	<-inStep
	close(stop)
	select {
	case <-done:
		t.Fatal("Run returned while a step was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(finish)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return after the step finished")
	}
	if ctxErrAtEnd != nil {
		t.Errorf("the step's context was already over when its answer came: %v", ctxErrAtEnd)
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("%d steps were started; nothing may be claimed after stop", got)
	}
}

// A step that does not end is cut off when the grace time is over.
func TestRunnerCutsAStepOffAfterTheGraceTime(t *testing.T) {
	noLeak(t)
	inStep := make(chan struct{})
	var once sync.Once
	saga := sagaFunc(func(ctx context.Context) (app.Advance, error) {
		once.Do(func() { close(inStep) })
		<-ctx.Done()
		return app.Advance{}, ctx.Err()
	})
	stop := make(chan struct{})
	wait := started(context.Background(), t, newRunner(t, worker.RunnerConfig{Saga: saga, Workers: 3, Grace: 150 * time.Millisecond}).Run, stop)
	<-inStep
	begun := time.Now()
	close(stop)
	wait(2 * time.Second)
	if took := time.Since(begun); took < 100*time.Millisecond || took > time.Second {
		t.Errorf("the runner ended %s after stop; the grace time is 150 ms", took)
	}
}

// Cancelling the context ends everything at once, grace time or not.
func TestRunnerEndsAtOnceWhenItsContextEnds(t *testing.T) {
	noLeak(t)
	inStep := make(chan struct{})
	var once sync.Once
	saga := sagaFunc(func(ctx context.Context) (app.Advance, error) {
		once.Do(func() { close(inStep) })
		<-ctx.Done()
		return app.Advance{}, ctx.Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	wait := started(ctx, t, newRunner(t, worker.RunnerConfig{Saga: saga, Workers: 4, Grace: time.Hour}).Run, make(chan struct{}))
	<-inStep
	cancel()
	wait(time.Second)
}

func TestRunnerEndsWhileIdleAndWhileBackingOff(t *testing.T) {
	noLeak(t)
	for name, answer := range map[string]error{"idle": nil, "backing off": errors.New("boom")} {
		saga := sagaFunc(func(context.Context) (app.Advance, error) { return app.Advance{}, answer })
		stop := make(chan struct{})
		wait := started(context.Background(), t, newRunner(t, worker.RunnerConfig{
			Saga: saga, Workers: 2, IdleSleep: time.Hour, BackoffMin: time.Hour, BackoffMax: time.Hour,
		}).Run, stop)
		time.Sleep(20 * time.Millisecond)
		close(stop)
		wait(time.Second)
		_ = name
	}
}

// --- the gauge refresher -----------------------------------------------------

func TestGaugesMeasureAtOnceAndThenAgain(t *testing.T) {
	noLeak(t)
	var calls atomic.Int64
	gauges, err := worker.NewGauges(worker.GaugesConfig{
		Interval: 20 * time.Millisecond,
		Refresh: func(ctx context.Context) error {
			if _, ok := ctx.Deadline(); !ok {
				t.Error("a measurement has no time limit")
			}
			if calls.Add(1)%2 == 0 {
				return errors.New("the database is away") // must not end the loop
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	wait := started(context.Background(), t, gauges.Run, stop)
	eventually(t, "the first measurement", func() bool { return calls.Load() >= 1 })
	eventually(t, "further measurements, also after a failed one", func() bool { return calls.Load() >= 5 })
	close(stop)
	wait(time.Second)

	if _, err := worker.NewGauges(worker.GaugesConfig{}); err == nil {
		t.Error("a refresher with nothing to call was accepted")
	}
}

func TestGaugesEndWhenTheContextEnds(t *testing.T) {
	noLeak(t)
	gauges, err := worker.NewGauges(worker.GaugesConfig{
		Interval: time.Hour,
		Refresh:  func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	wait := started(ctx, t, gauges.Run, make(chan struct{}))
	time.Sleep(20 * time.Millisecond)
	cancel()
	wait(time.Second)
}
