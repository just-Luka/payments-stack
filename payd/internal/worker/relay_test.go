package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/adapters/memstore"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/worker"
	"github.com/just-Luka/payments-stack/payd/routing"
)

// fakeOutbox is an outbox that hands out what the test put in and
// records what the relay does with it.
type fakeOutbox struct {
	mu       sync.Mutex
	pending  [][]app.OutboxRow // one entry per claim
	claimErr error
	markErr  error
	claims   []string // the token of each claim
	marked   map[string][]int64
	released map[string][]int64
}

func newFakeOutbox(batches ...[]app.OutboxRow) *fakeOutbox {
	return &fakeOutbox{pending: batches, marked: map[string][]int64{}, released: map[string][]int64{}}
}

func (f *fakeOutbox) ClaimOutbox(ctx context.Context, token string, _ int, _ time.Duration) ([]app.OutboxRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claims = append(f.claims, token)
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	if len(f.pending) == 0 {
		return nil, nil
	}
	rows := f.pending[0]
	f.pending = f.pending[1:]
	return rows, nil
}

func (f *fakeOutbox) MarkOutboxSent(_ context.Context, token string, ids []int64) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.markErr != nil {
		return 0, f.markErr
	}
	f.marked[token] = append(f.marked[token], ids...)
	return int64(len(ids)), nil
}

func (f *fakeOutbox) ReleaseOutbox(ctx context.Context, token string, ids []int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.released[token] = append(f.released[token], ids...)
	return nil
}

func (f *fakeOutbox) OutboxStats(context.Context) (app.OutboxStats, error) {
	return app.OutboxStats{}, nil
}

func (f *fakeOutbox) claimCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.claims)
}

// publisherFunc is a publisher whose behaviour the test writes.
type publisherFunc func(ctx context.Context, rows []app.OutboxRow) []error

func (f publisherFunc) Publish(ctx context.Context, rows []app.OutboxRow) []error {
	return f(ctx, rows)
}

func rows(ids ...int64) []app.OutboxRow {
	out := make([]app.OutboxRow, len(ids))
	for i, id := range ids {
		out[i] = app.OutboxRow{ID: id, EventID: fmt.Sprintf("event-%d", id), PaymentID: fmt.Sprintf("payment-%d", id), Sequence: 1, Payload: []byte("{}")}
	}
	return out
}

func newRelay(t *testing.T, cfg worker.RelayConfig) *worker.Relay {
	t.Helper()
	if cfg.Grace == 0 {
		cfg.Grace = time.Second
	}
	if cfg.IdleSleep == 0 {
		cfg.IdleSleep = 5 * time.Millisecond
	}
	if cfg.BackoffMin == 0 {
		cfg.BackoffMin, cfg.BackoffMax = 5*time.Millisecond, 20*time.Millisecond
	}
	r, err := worker.NewRelay(cfg)
	if err != nil {
		t.Fatalf("NewRelay: %v", err)
	}
	return r
}

func TestRelayChecksItsConfig(t *testing.T) {
	ok := publisherFunc(func(_ context.Context, rows []app.OutboxRow) []error { return make([]error, len(rows)) })
	for name, cfg := range map[string]worker.RelayConfig{
		"no outbox":    {Publisher: ok, Grace: time.Second},
		"no publisher": {Outbox: newFakeOutbox(), Grace: time.Second},
		"no grace":     {Outbox: newFakeOutbox(), Publisher: ok},
		"a claim that ends before the publish gives up": {
			Outbox: newFakeOutbox(), Publisher: ok, Grace: time.Second, ClaimTTL: 5 * time.Second, PublishTimeout: 5 * time.Second,
		},
	} {
		if _, err := worker.NewRelay(cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// What the broker acknowledged is marked as sent, the rest is given back,
// both under the token of the claim.
func TestRelayMarksWhatWasAcknowledgedAndReleasesTheRest(t *testing.T) {
	noLeak(t)
	outbox := newFakeOutbox(rows(1, 2, 3))
	var published [][]app.OutboxRow
	publisher := publisherFunc(func(ctx context.Context, batch []app.OutboxRow) []error {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("the publish has no time limit")
		}
		published = append(published, batch)
		return []error{nil, errors.New("the broker did not answer"), nil}
	})
	stop := make(chan struct{})
	wait := started(context.Background(), t, newRelay(t, worker.RelayConfig{Outbox: outbox, Publisher: publisher}).Run, stop)
	eventually(t, "the batch was handled and the relay asked again", func() bool { return outbox.claimCount() >= 2 })
	close(stop)
	wait(time.Second)

	outbox.mu.Lock()
	defer outbox.mu.Unlock()
	token := outbox.claims[0]
	if len(published) != 1 || len(published[0]) != 3 {
		t.Fatalf("published %v", published)
	}
	if !slices.Equal(outbox.marked[token], []int64{1, 3}) {
		t.Errorf("marked under the claim's token: %v (all: %v)", outbox.marked[token], outbox.marked)
	}
	if !slices.Equal(outbox.released[token], []int64{2}) {
		t.Errorf("released under the claim's token: %v (all: %v)", outbox.released[token], outbox.released)
	}
	if slices.Contains(outbox.claims[1:], token) {
		t.Error("a token was used for two claims")
	}
}

// A publisher that answers for fewer rows than it was given has
// acknowledged only those.
func TestRelayTreatsAMissingAnswerAsNoAcknowledgement(t *testing.T) {
	noLeak(t)
	outbox := newFakeOutbox(rows(1, 2))
	publisher := publisherFunc(func(context.Context, []app.OutboxRow) []error { return []error{nil} })
	stop := make(chan struct{})
	wait := started(context.Background(), t, newRelay(t, worker.RelayConfig{Outbox: outbox, Publisher: publisher}).Run, stop)
	eventually(t, "the batch was handled", func() bool { return outbox.claimCount() >= 2 })
	close(stop)
	wait(time.Second)
	outbox.mu.Lock()
	defer outbox.mu.Unlock()
	if !slices.Equal(outbox.marked[outbox.claims[0]], []int64{1}) || !slices.Equal(outbox.released[outbox.claims[0]], []int64{2}) {
		t.Errorf("marked %v, released %v", outbox.marked, outbox.released)
	}
}

// While the broker or the database is away the relay pauses between its
// tries instead of spinning.
func TestRelayBacksOffAfterAFailure(t *testing.T) {
	for name, outbox := range map[string]*fakeOutbox{
		"the broker fails":  newFakeOutbox(slices.Repeat([][]app.OutboxRow{rows(1)}, 1000)...),
		"the claim fails":   {claimErr: app.ErrUnavailable, marked: map[string][]int64{}, released: map[string][]int64{}},
		"the marking fails": {pending: slices.Repeat([][]app.OutboxRow{rows(1)}, 1000), markErr: app.ErrUnavailable, marked: map[string][]int64{}, released: map[string][]int64{}},
	} {
		t.Run(name, func(t *testing.T) {
			noLeak(t)
			publisher := publisherFunc(func(_ context.Context, batch []app.OutboxRow) []error {
				if name == "the broker fails" {
					return []error{errors.New("no broker")}
				}
				return make([]error, len(batch))
			})
			stop := make(chan struct{})
			wait := started(context.Background(), t, newRelay(t, worker.RelayConfig{
				Outbox: outbox, Publisher: publisher, BackoffMin: 20 * time.Millisecond, BackoffMax: 80 * time.Millisecond,
			}).Run, stop)
			time.Sleep(400 * time.Millisecond)
			close(stop)
			wait(time.Second)
			// Pauses of 20, 40, 80, 80, ... ms: about 7 passes; fewer when
			// the marking fails, which is tried several times in a pass.
			// Without a pause there would be thousands.
			if got := outbox.claimCount(); got < 2 || got > 15 {
				t.Errorf("%d passes in 400 ms of failures", got)
			}
		})
	}
}

// After stop the relay still sends what is in the outbox, and then ends.
func TestRelayEmptiesTheOutboxAfterStop(t *testing.T) {
	noLeak(t)
	outbox := newFakeOutbox(rows(1), rows(2), rows(3))
	var published atomic.Int64
	firstPublish := make(chan struct{})
	goOn := make(chan struct{})
	publisher := publisherFunc(func(_ context.Context, batch []app.OutboxRow) []error {
		if published.Add(1) == 1 {
			close(firstPublish)
			<-goOn
		}
		return make([]error, len(batch))
	})
	stop := make(chan struct{})
	wait := started(context.Background(), t, newRelay(t, worker.RelayConfig{Outbox: outbox, Publisher: publisher, IdleSleep: time.Hour}).Run, stop)
	<-firstPublish
	close(stop) // in the middle of the first batch
	close(goOn)
	wait(time.Second)
	if got := published.Load(); got != 3 {
		t.Errorf("%d batches were published; the outbox held 3", got)
	}
	outbox.mu.Lock()
	defer outbox.mu.Unlock()
	if len(outbox.marked) != 3 {
		t.Errorf("marked: %v", outbox.marked)
	}
}

// After stop a relay that meets a failure ends; it does not wait and try
// again into the shutdown.
func TestRelayEndsOnAFailureAfterStop(t *testing.T) {
	noLeak(t)
	outbox := newFakeOutbox(slices.Repeat([][]app.OutboxRow{rows(1)}, 100)...)
	publisher := publisherFunc(func(context.Context, []app.OutboxRow) []error { return []error{errors.New("no broker")} })
	stop := make(chan struct{})
	close(stop)
	wait := started(context.Background(), t, newRelay(t, worker.RelayConfig{Outbox: outbox, Publisher: publisher, BackoffMin: time.Hour, BackoffMax: time.Hour}).Run, stop)
	wait(time.Second)
	if got := outbox.claimCount(); got != 1 {
		t.Errorf("%d passes after stop", got)
	}
}

// A broker that never answers cannot hold the relay beyond its grace time,
// and the rows are given back.
func TestRelayGivesUpAfterTheGraceTime(t *testing.T) {
	noLeak(t)
	outbox := newFakeOutbox(rows(1, 2))
	inPublish := make(chan struct{})
	publisher := publisherFunc(func(ctx context.Context, batch []app.OutboxRow) []error {
		close(inPublish)
		<-ctx.Done()
		return slices.Repeat([]error{ctx.Err()}, len(batch))
	})
	stop := make(chan struct{})
	wait := started(context.Background(), t, newRelay(t, worker.RelayConfig{Outbox: outbox, Publisher: publisher, Grace: 100 * time.Millisecond}).Run, stop)
	<-inPublish
	begun := time.Now()
	close(stop)
	wait(2 * time.Second)
	if took := time.Since(begun); took < 50*time.Millisecond || took > time.Second {
		t.Errorf("the relay ended %s after stop; the grace time is 100 ms", took)
	}
	outbox.mu.Lock()
	defer outbox.mu.Unlock()
	if !slices.Equal(outbox.released[outbox.claims[0]], []int64{1, 2}) || len(outbox.marked) != 0 {
		t.Errorf("marked %v, released %v", outbox.marked, outbox.released)
	}
}

func TestRelayEndsAtOnceWhenItsContextEnds(t *testing.T) {
	noLeak(t)
	outbox := newFakeOutbox(rows(1))
	inPublish := make(chan struct{})
	publisher := publisherFunc(func(ctx context.Context, batch []app.OutboxRow) []error {
		close(inPublish)
		<-ctx.Done()
		return slices.Repeat([]error{ctx.Err()}, len(batch))
	})
	ctx, cancel := context.WithCancel(context.Background())
	wait := started(ctx, t, newRelay(t, worker.RelayConfig{Outbox: outbox, Publisher: publisher, Grace: time.Hour}).Run, make(chan struct{}))
	<-inPublish
	cancel()
	wait(time.Second)

	// And while it is idle.
	ctx, cancel = context.WithCancel(context.Background())
	wait = started(ctx, t, newRelay(t, worker.RelayConfig{
		Outbox:    newFakeOutbox(),
		Publisher: publisherFunc(func(context.Context, []app.OutboxRow) []error { return nil }),
		IdleSleep: time.Hour,
	}).Run, make(chan struct{}))
	time.Sleep(20 * time.Millisecond)
	cancel()
	wait(time.Second)
}

// The whole core in memory: payments are created, the saga runner takes
// them to a provider, the provider's events complete them, and three
// relays publish at once through a broker that fails one batch in four.
// Every event must be published, and the events of each payment in the
// order of their sequence.
func TestRunnerAndRelaysPublishEveryEventOfEveryPaymentInOrder(t *testing.T) {
	noLeak(t)
	routes, err := domain.ParseRoutes(routing.Default)
	if err != nil {
		t.Fatal(err)
	}
	store := memstore.New(app.SystemClock{})
	gateway := apptest.NewGateway()
	service, err := app.New(app.Config{Store: store, Gateway: gateway, Routes: routes, Outbox: store})
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu        sync.Mutex
		published = map[string][]int64{} // payment → sequences in the order they were acknowledged
	)
	publisher := publisherFunc(func(_ context.Context, batch []app.OutboxRow) []error {
		errs := make([]error, len(batch))
		if rand.IntN(4) == 0 {
			for i := range errs {
				errs[i] = errors.New("the broker hiccuped")
			}
			return errs
		}
		seen := map[string]bool{}
		mu.Lock()
		defer mu.Unlock()
		for _, row := range batch {
			if seen[row.PaymentID] {
				t.Errorf("two rows of payment %s in one batch", row.PaymentID)
			}
			seen[row.PaymentID] = true
			var event app.PaymentEvent
			if err := json.Unmarshal(row.Payload, &event); err != nil || event.Sequence != row.Sequence || event.PaymentID != row.PaymentID {
				t.Errorf("row %d does not carry its own event: %v", row.ID, err)
			}
			published[row.PaymentID] = append(published[row.PaymentID], row.Sequence)
		}
		return errs
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := make(chan struct{})
	var loops sync.WaitGroup
	runner := newRunner(t, worker.RunnerConfig{Saga: service, Workers: 3})
	loops.Go(func() { _ = runner.Run(ctx, stop) })
	for range 3 {
		relay := newRelay(t, worker.RelayConfig{Outbox: store, Publisher: publisher, Batch: 7})
		loops.Go(func() { _ = relay.Run(ctx, stop) })
	}

	const payments = 40
	var ids []string
	for i := range payments {
		created, err := service.CreatePayment(ctx, app.CreateRequest{
			IdempotencyKey: fmt.Sprintf("key-%d", i), AccountID: fmt.Sprintf("acc-%d", i%5),
			Direction: domain.Deposit, AmountMinor: 1000, Currency: "EUR", Method: domain.Card, InstrumentToken: "tok_ok_12345678",
		})
		if err != nil {
			t.Fatalf("CreatePayment: %v", err)
		}
		ids = append(ids, created.Payment.ID)
	}
	// The provider's word for each payment, once its attempt is accepted.
	for i, id := range ids {
		var attempt domain.Attempt
		eventually(t, "the attempt was accepted", func() bool {
			details, err := service.GetPayment(ctx, id)
			if err != nil || len(details.Attempts) == 0 || details.Attempts[0].State != domain.AttemptAccepted {
				return false
			}
			attempt = details.Attempts[0]
			return true
		})
		result, err := service.ApplyProviderEvent(ctx, app.ProviderEvent{
			EventID: fmt.Sprintf("alpha:evt-%d", i), Provider: attempt.Provider, AttemptID: attempt.ID, PaymentID: id,
			Status: "SUCCEEDED", AmountMinor: 1000, Currency: "EUR",
		})
		if err != nil || result.Outcome != app.EventApplied {
			t.Fatalf("ApplyProviderEvent: %+v, %v", result, err)
		}
	}

	eventually(t, "the outbox is empty", func() bool {
		stats, err := store.OutboxStats(ctx)
		return err == nil && stats.Pending == 0
	})
	close(stop)
	loops.Wait()

	mu.Lock()
	defer mu.Unlock()
	for _, id := range ids {
		got := published[id]
		// A copy may follow its original, never come before it: without
		// the copies the sequences are 1, 2, 3.
		var first []int64
		for _, seq := range got {
			if !slices.Contains(first, seq) {
				first = append(first, seq)
			}
		}
		if !slices.Equal(first, []int64{1, 2, 3}) {
			t.Errorf("payment %s: published sequences %v", id, got)
		}
	}
	for _, row := range store.Dump().Outbox {
		if !row.Sent {
			t.Errorf("outbox row %d was never marked as sent", row.ID)
		}
	}
}

// Marking and releasing end a claim. A database that failed once is asked
// again within the same pass, so that a dropped connection does not leave
// rows claimed until the claim runs out.
func TestRelayInsistsOnEndingItsClaim(t *testing.T) {
	noLeak(t)
	outbox := &flakyOutbox{fakeOutbox: newFakeOutbox(rows(1, 2))}
	outbox.markFailures.Store(2)
	outbox.releaseFailures.Store(2)
	publisher := publisherFunc(func(context.Context, []app.OutboxRow) []error {
		return []error{nil, errors.New("the broker did not answer")}
	})
	stop := make(chan struct{})
	wait := started(context.Background(), t, newRelay(t, worker.RelayConfig{Outbox: outbox, Publisher: publisher}).Run, stop)
	eventually(t, "the batch was handled", func() bool { return outbox.claimCount() >= 2 })
	close(stop)
	wait(time.Second)

	outbox.mu.Lock()
	defer outbox.mu.Unlock()
	token := outbox.claims[0]
	if !slices.Equal(outbox.marked[token], []int64{1}) || !slices.Equal(outbox.released[token], []int64{2}) {
		t.Errorf("marked %v, released %v", outbox.marked, outbox.released)
	}
	if outbox.markFailures.Load() > 0 || outbox.releaseFailures.Load() > 0 {
		t.Error("the relay gave up before the database answered")
	}
}

// flakyOutbox fails the first tries to mark and to release.
type flakyOutbox struct {
	*fakeOutbox
	markFailures    atomic.Int64
	releaseFailures atomic.Int64
}

func (f *flakyOutbox) MarkOutboxSent(ctx context.Context, token string, ids []int64) (int64, error) {
	if f.markFailures.Add(-1) >= 0 {
		return 0, app.ErrUnavailable
	}
	return f.fakeOutbox.MarkOutboxSent(ctx, token, ids)
}

func (f *flakyOutbox) ReleaseOutbox(ctx context.Context, token string, ids []int64) error {
	if f.releaseFailures.Add(-1) >= 0 {
		return app.ErrUnavailable
	}
	return f.fakeOutbox.ReleaseOutbox(ctx, token, ids)
}
