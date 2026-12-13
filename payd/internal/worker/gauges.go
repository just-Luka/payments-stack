package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// GaugesConfig is what the gauge refresher needs. Refresh is required.
type GaugesConfig struct {
	// Refresh measures the gauges once.
	Refresh func(ctx context.Context) error
	// Interval is the time between two measurements. Default 5 s.
	Interval time.Duration
	// Timeout bounds one measurement. Default 5 s.
	Timeout time.Duration
	Logger  *slog.Logger
}

// Gauges measures the service's gauges again and again: the outbox
// backlog, the payments that wait for a person, the sums of the ledger.
type Gauges struct {
	cfg GaugesConfig
}

// NewGauges checks the configuration.
func NewGauges(cfg GaugesConfig) (*Gauges, error) {
	if cfg.Refresh == nil {
		return nil, errors.New("worker: the gauge refresher needs something to call")
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 5 * time.Second
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Gauges{cfg: cfg}, nil
}

// Run measures at once and then every interval, until stop is closed or
// ctx ends. A measurement that fails is logged and leaves the gauges as
// they were.
func (g *Gauges) Run(ctx context.Context, stop <-chan struct{}) error {
	for {
		measureCtx, cancel := context.WithTimeout(ctx, g.cfg.Timeout)
		err := g.cfg.Refresh(measureCtx)
		cancel()
		if err != nil && ctx.Err() == nil {
			g.cfg.Logger.WarnContext(ctx, "the gauges could not be measured", slog.Any("error", err))
		}
		if !sleep(ctx, stop, g.cfg.Interval) {
			return nil
		}
	}
}
