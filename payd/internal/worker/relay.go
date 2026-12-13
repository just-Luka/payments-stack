package worker

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/app"
)

const (
	defaultRelayBatch     = 100
	defaultRelayClaimTTL  = 30 * time.Second
	defaultPublishTimeout = 10 * time.Second
	// endClaimTries is how often the relay tries to mark or release rows.
	endClaimTries = 4
)

// RelayConfig is what the outbox relay needs. Outbox, Publisher and Grace
// are required.
type RelayConfig struct {
	Outbox    app.Outbox
	Publisher app.EventPublisher
	// IDs makes the token of each claim. Default app.RandomIDs.
	IDs app.IDGenerator
	// Batch is the largest number of rows claimed at once. Default 100.
	Batch int
	// ClaimTTL is how long a claim on rows lasts if the relay dies with
	// it. It must be longer than PublishTimeout. Default 30 s.
	ClaimTTL time.Duration
	// PublishTimeout bounds the wait for the broker. Default 10 s.
	PublishTimeout time.Duration
	// IdleSleep is the pause when the outbox is empty. Default 200 ms.
	IdleSleep  time.Duration
	BackoffMin time.Duration
	BackoffMax time.Duration
	// Grace is how long the relay may go on after stop, to hand what it
	// claimed to the broker and to empty the outbox.
	Grace  time.Duration
	Logger *slog.Logger
}

// Relay moves payment events from the outbox to the broker.
//
// It claims the oldest pending rows, at most one per payment, publishes
// them with no transaction open, marks the acknowledged rows as sent and
// gives the others back. Because only the earliest unsent row of a
// payment can be claimed, the next event of a payment is not published
// before the one before it was acknowledged. Any number of relays can run
// together.
//
// An event can be published twice: when the mark fails after the publish,
// or when a claim ran out while the broker was slow. A copy has the same
// event_id and sequence as the original.
type Relay struct {
	cfg RelayConfig
}

// NewRelay checks the configuration.
func NewRelay(cfg RelayConfig) (*Relay, error) {
	if cfg.Outbox == nil || cfg.Publisher == nil {
		return nil, errors.New("worker: the relay needs an outbox and a publisher")
	}
	if cfg.Grace <= 0 {
		return nil, errors.New("worker: the relay needs a grace time")
	}
	if cfg.IDs == nil {
		cfg.IDs = app.RandomIDs{}
	}
	if cfg.Batch <= 0 {
		cfg.Batch = defaultRelayBatch
	}
	if cfg.ClaimTTL <= 0 {
		cfg.ClaimTTL = defaultRelayClaimTTL
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = defaultPublishTimeout
	}
	if cfg.ClaimTTL <= cfg.PublishTimeout {
		return nil, errors.New("worker: the relay's claim must outlive a publish")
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
	return &Relay{cfg: cfg}, nil
}

// Run relays until stop is closed or ctx ends.
//
// After stop the relay finishes the rows it holds and goes on until the
// outbox is empty, a pass fails, or the grace time is over. Rows that are
// left stay pending; the next relay sends them.
func (r *Relay) Run(ctx context.Context, stop <-chan struct{}) error {
	work, cancel := workContext(ctx, stop, r.cfg.Grace)
	defer cancel()

	pause := time.Duration(0)
	for work.Err() == nil {
		claimed, clean := r.pass(work)
		stopping := stopped(stop)
		switch {
		case !clean:
			if stopping {
				return nil
			}
			pause = nextPause(pause, r.cfg.BackoffMin, r.cfg.BackoffMax)
			if !sleep(ctx, stop, spread(pause, 0.2)) && ctx.Err() != nil {
				return nil
			}
		case claimed > 0:
			pause = 0 // there may be more: look again at once
		case stopping:
			return nil
		default:
			pause = 0
			if !sleep(ctx, stop, spread(r.cfg.IdleSleep, 0.5)) && ctx.Err() != nil {
				return nil
			}
		}
	}
	return nil
}

// pass claims one batch and takes it to its end. clean is false if
// anything failed: the caller pauses before the next pass.
func (r *Relay) pass(ctx context.Context) (claimed int, clean bool) {
	log := r.cfg.Logger
	token := r.cfg.IDs.NewID()
	rows, err := r.cfg.Outbox.ClaimOutbox(ctx, token, r.cfg.Batch, r.cfg.ClaimTTL)
	if err != nil {
		if ctx.Err() == nil {
			log.WarnContext(ctx, "the relay cannot claim outbox rows", slog.Any("error", err))
		}
		return 0, false
	}
	if len(rows) == 0 {
		return 0, true
	}

	publishCtx, cancel := context.WithTimeout(ctx, r.cfg.PublishTimeout)
	results := r.cfg.Publisher.Publish(publishCtx, rows)
	cancel()

	var (
		acked, failed []int64
		firstErr      error
	)
	for i, row := range rows {
		if i < len(results) && results[i] == nil {
			acked = append(acked, row.ID)
			continue
		}
		failed = append(failed, row.ID)
		if firstErr == nil && i < len(results) {
			firstErr = results[i]
		}
	}

	clean = true
	if len(acked) > 0 {
		var marked int64
		// Worth more than one try: until these rows are marked, the next
		// event of each of their payments cannot be claimed by anyone.
		err := r.insist(ctx, func() (err error) {
			marked, err = r.cfg.Outbox.MarkOutboxSent(ctx, token, acked)
			return err
		})
		switch {
		case err != nil:
			// The rows stay claimed until the claim runs out, and are then
			// published once more.
			clean = false
			log.WarnContext(ctx, "published events could not be marked as sent; they will be published again",
				slog.Int("rows", len(acked)), slog.Any("error", err))
		case marked < int64(len(acked)):
			// The broker took longer than the claim lasts, and another
			// relay took the rows over. It publishes them again.
			log.WarnContext(ctx, "the relay's claim ran out during a publish; some events are published twice",
				slog.Int64("marked", marked), slog.Int("published", len(acked)))
		}
	}
	if len(failed) > 0 {
		clean = false
		log.WarnContext(ctx, "events could not be published; they stay in the outbox",
			slog.Int("rows", len(failed)), slog.Any("error", firstErr))
		// Given back at once, so that nobody waits for the claim to run
		// out. The context of the pass may be over: this is worth a moment.
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err := r.insist(releaseCtx, func() error { return r.cfg.Outbox.ReleaseOutbox(releaseCtx, token, failed) })
		cancel()
		if err != nil {
			log.WarnContext(ctx, "outbox rows could not be released; their claim will run out", slog.Any("error", err))
		}
	}
	return len(rows), clean
}

// insist calls fn until it succeeds, a few times, with a short pause that
// grows. It is for the two writes that end a claim: if they fail, the
// rows stay claimed until the claim runs out, and with them the later
// events of their payments. A database that dropped one connection
// answers on the next.
func (r *Relay) insist(ctx context.Context, fn func() error) error {
	pause := r.cfg.BackoffMin
	var err error
	for try := 1; ; try++ {
		if err = fn(); err == nil || try == endClaimTries || ctx.Err() != nil {
			return err
		}
		timer := time.NewTimer(pause)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return err
		}
		pause = min(2*pause, r.cfg.BackoffMax)
	}
}
