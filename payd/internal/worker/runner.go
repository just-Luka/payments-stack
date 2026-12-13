package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/app"
)

// Saga is the use case the runner drives.
type Saga interface {
	AdvancePayment(ctx context.Context) (app.Advance, error)
}

// RunnerConfig is what the saga runner needs. Saga and Grace are required.
type RunnerConfig struct {
	Saga Saga
	// Workers is the number of payments that can be advanced at once.
	// Default 4.
	Workers int
	// IdleSleep is the pause of a worker that found no payment due. Each
	// pause is spread around this value, so that workers which started
	// together do not ask together for ever. Default 200 ms.
	IdleSleep time.Duration
	// The pause after a failure starts at BackoffMin and doubles up to
	// BackoffMax.
	BackoffMin time.Duration
	BackoffMax time.Duration
	// Grace is how long a step in flight may go on after stop. It should
	// be the time limit of one call to the gateway plus a little, so that
	// an answer already on its way can still be stored.
	Grace  time.Duration
	Logger *slog.Logger
}

// Runner is the saga runner: a number of workers that each claim a due
// payment, advance it, and look for the next.
type Runner struct {
	cfg RunnerConfig
}

// NewRunner checks the configuration.
func NewRunner(cfg RunnerConfig) (*Runner, error) {
	if cfg.Saga == nil {
		return nil, errors.New("worker: the saga is required")
	}
	if cfg.Grace <= 0 {
		return nil, errors.New("worker: the runner needs a grace time")
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if cfg.IdleSleep <= 0 {
		cfg.IdleSleep = defaultIdleSleep
	}
	if cfg.BackoffMin <= 0 {
		cfg.BackoffMin = defaultMinBackoff
	}
	if cfg.BackoffMax < cfg.BackoffMin {
		cfg.BackoffMax = max(defaultMaxBackoff, cfg.BackoffMin)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Runner{cfg: cfg}, nil
}

// Run starts the workers and returns when all of them have ended.
//
// After stop no worker claims another payment. A worker that is in the
// middle of one goes on for at most the grace time: a call to the gateway
// ends with its answer or its time limit, and the answer is stored. What
// is left of the payment stays scheduled in the database, and whoever
// runs next carries on.
func (r *Runner) Run(ctx context.Context, stop <-chan struct{}) error {
	work, cancel := workContext(ctx, stop, r.cfg.Grace)
	defer cancel()

	var wg sync.WaitGroup
	for range r.cfg.Workers {
		wg.Go(func() { r.loop(ctx, work, stop) })
	}
	wg.Wait()
	return nil
}

func (r *Runner) loop(ctx, work context.Context, stop <-chan struct{}) {
	pause := time.Duration(0)
	for !stopped(stop) && ctx.Err() == nil {
		advance, err := r.cfg.Saga.AdvancePayment(work)
		switch {
		case err == nil && advance.Claimed:
			// There may be more that is due: look again at once.
			pause = 0
			continue
		case err == nil:
			pause = 0
			if !sleep(ctx, stop, spread(r.cfg.IdleSleep, 0.5)) {
				return
			}
			continue
		case errors.Is(err, app.ErrClaimLost):
			// Another worker took the payment over and carries on with
			// it. Nothing is wrong.
			r.cfg.Logger.InfoContext(ctx, "a claim was taken over by another worker", slog.Any("error", err))
			pause = 0
			continue
		case errors.Is(err, app.ErrClaimExpiring):
			// This worker stood still for most of its claim and made no
			// call. The payment waits for the claim to run out. Worth a
			// warning: something held the process up.
			r.cfg.Logger.WarnContext(ctx, "a worker was too slow for its claim and made no call", slog.Any("error", err))
			pause = 0
			continue
		case work.Err() != nil:
			// The step was cut off by the shutdown. Its claim runs out,
			// and the next owner repeats the step.
			r.cfg.Logger.WarnContext(ctx, "a saga step was cut off by the shutdown", slog.Any("error", err))
			return
		case errors.Is(err, app.ErrUnavailable):
			r.cfg.Logger.WarnContext(ctx, "the saga runner cannot reach the database", slog.Any("error", err))
		default:
			r.cfg.Logger.ErrorContext(ctx, "a saga step failed", slog.Any("error", err))
		}
		// Asking a database that is down again at once helps nobody.
		pause = nextPause(pause, r.cfg.BackoffMin, r.cfg.BackoffMax)
		if !sleep(ctx, stop, spread(pause, 0.2)) {
			return
		}
	}
}
