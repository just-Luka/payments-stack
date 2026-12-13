//go:build integration

package pgstore_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/just-Luka/payments-stack/internal/testkit"
	"github.com/just-Luka/payments-stack/payd/internal/adapters/pgstore"
	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
	"github.com/just-Luka/payments-stack/payd/migrations"
)

var (
	server *testkit.Postgres
	ctx    = context.Background()
)

func TestMain(m *testing.M) { os.Exit(runWithPostgres(m)) }

func runWithPostgres(m *testing.M) int {
	var err error
	server, err = testkit.StartPostgres(ctx)
	defer func() {
		if err := server.Stop(context.Background()); err != nil {
			fmt.Fprintln(os.Stderr, "stop postgres:", err)
		}
	}()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

func uuid(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }

// newPayment is a payment as CreatePayment would store it.
func newPayment(n int, at time.Time) domain.Payment {
	return domain.Payment{
		ID: uuid(n), AccountID: "acc-1", Direction: domain.Deposit, AmountMinor: 1250, Currency: "EUR",
		Method: domain.Card, InstrumentToken: "tok_ok_4242424242424242", State: domain.PaymentCreated,
		CreatedAt: at, UpdatedAt: at, Deadline: at.Add(15 * time.Minute), NextActionAt: at,
	}
}

func open(t *testing.T) (*pgstore.Store, *pgxpool.Pool) {
	t.Helper()
	pool := server.Database(t, migrations.Apply)
	return pgstore.New(pool), pool
}

func inTx(t *testing.T, store *pgstore.Store, fn func(tx app.Tx) error) {
	t.Helper()
	if err := store.InTx(ctx, fn); err != nil {
		t.Fatalf("transaction: %v", err)
	}
}

// insert stores n payments that are due now and returns them.
func insert(t *testing.T, store *pgstore.Store, n int) []domain.Payment {
	t.Helper()
	var out []domain.Payment
	inTx(t, store, func(tx app.Tx) error {
		for i := 1; i <= n; i++ {
			p := newPayment(i, tx.Now().Add(-time.Second))
			if fresh, err := tx.InsertPayment(ctx, p, fmt.Sprintf("key-%d", i), "hash"); err != nil || !fresh {
				return fmt.Errorf("insert payment %d: fresh=%v, err=%w", i, fresh, err)
			}
			out = append(out, p)
		}
		return nil
	})
	return out
}

func TestMigrationsApplyOnceHoweverOftenAndHoweverManyAtOnce(t *testing.T) {
	pool := server.Database(t, nil)

	// Eight instances start together against an empty database.
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Go(func() { errs[i] = migrations.Apply(ctx, pool) })
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("instance %d: %v", i, err)
		}
	}
	// And one more start later changes nothing.
	if err := migrations.Apply(ctx, pool); err != nil {
		t.Fatalf("a second start: %v", err)
	}

	rows, err := pool.Query(ctx, `SELECT name FROM public.schema_migration ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if want := []string{"0001_payments.sql", "0002_ledger.sql"}; !slices.Equal(names, want) {
		t.Errorf("recorded %v, want %v", names, want)
	}

	// The advisory lock was given back: nothing holds one now.
	var held int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory'`).Scan(&held); err != nil || held != 0 {
		t.Errorf("%d advisory locks are still held (%v)", held, err)
	}

	// Every index the migrations promise is there.
	wantIndexes := []string{
		"payments.payment_idempotency_key", "payments.payment_due", "payments.payment_needs_review",
		"payments.attempt_one_not_failed", "payments.attempt_payment_seq", "payments.attempt_payment_provider",
		"payments.outbox_unsent", "payments.outbox_payment_sequence",
		"ledger.transfer_payment_kind", "ledger.transfer_hold_ends_once", "ledger.account_owner_kind_currency",
	}
	for _, name := range wantIndexes {
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, name).Scan(&exists); err != nil || !exists {
			t.Errorf("index %s is missing (%v)", name, err)
		}
	}
}

func TestAPaymentComesBackAsItWasStored(t *testing.T) {
	store, pool := open(t)
	// Microseconds are what PostgreSQL keeps; a zone other than UTC must
	// not leak into what is read.
	at := time.Date(2026, 12, 1, 9, 30, 15, 123456000, time.FixedZone("east", 3*3600))
	p := newPayment(1, at)
	attempt := domain.Attempt{
		ID: uuid(100), PaymentID: p.ID, Seq: 1, Provider: "alpha", State: domain.AttemptInitiating,
		RoutingReason: "routes t1, CARD/EUR: alpha is choice 1 of 2", CreatedAt: at, UpdatedAt: at,
	}
	inTx(t, store, func(tx app.Tx) error {
		if fresh, err := tx.InsertPayment(ctx, p, "key-1", "hash-1"); err != nil || !fresh {
			return fmt.Errorf("insert: fresh=%v, err=%w", fresh, err)
		}
		if err := tx.InsertAttempt(ctx, attempt); err != nil {
			return err
		}
		if err := tx.NoteInitiateCall(ctx, attempt.ID); err != nil {
			return err
		}
		return tx.AppendHistory(ctx, p.ID, domain.HistoryEntry{Seq: 1, At: at, Type: domain.TypeCreated, Detail: "ünïcode \"quoted\" détail"})
	})

	// The id is found however it is spelled.
	got, err := store.Payment(ctx, "00000000-0000-4000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	want := p
	want.CreatedAt, want.UpdatedAt, want.Deadline, want.NextActionAt = at.UTC(), at.UTC(), p.Deadline.UTC(), at.UTC()
	if got.Payment != want {
		t.Errorf("payment\n got  %#v\n want %#v", got.Payment, want)
	}
	if got.Payment.CreatedAt.Location() != time.UTC {
		t.Errorf("created_at came back in %s", got.Payment.CreatedAt.Location())
	}
	if got.Payment.InstrumentToken.Reveal() != "tok_ok_4242424242424242" {
		t.Error("the instrument token was stored masked; the provider could not be called with it")
	}
	wantAttempt := attempt
	wantAttempt.CreatedAt, wantAttempt.UpdatedAt, wantAttempt.InitiateCalls = at.UTC(), at.UTC(), 1
	if len(got.Attempts) != 1 || got.Attempts[0] != wantAttempt {
		t.Errorf("attempts\n got  %#v\n want %#v", got.Attempts, wantAttempt)
	}
	if len(got.History) != 1 || got.History[0].Detail != "ünïcode \"quoted\" détail" || !got.History[0].At.Equal(at) {
		t.Errorf("history %#v", got.History)
	}

	if _, err := store.Payment(ctx, uuid(2)); !errors.Is(err, app.ErrNotFound) {
		t.Errorf("an unknown payment: %v, want not found", err)
	}

	// The stored row keeps the key and the hash for the replay check.
	inTx(t, store, func(tx app.Tx) error {
		stored, hash, found, err := tx.PaymentByKey(ctx, "key-1")
		if err != nil || !found || hash != "hash-1" || stored != want {
			return fmt.Errorf("by key: %#v, %q, %v, %w", stored, hash, found, err)
		}
		if _, _, found, err := tx.PaymentByKey(ctx, "key-2"); err != nil || found {
			return fmt.Errorf("by an unknown key: found=%v, err=%w", found, err)
		}
		return nil
	})
	var tokenInDB string
	if err := pool.QueryRow(ctx, `SELECT instrument_token FROM payments.payment`).Scan(&tokenInDB); err != nil || tokenInDB != "tok_ok_4242424242424242" {
		t.Errorf("instrument_token column holds %q (%v)", tokenInDB, err)
	}
}

func TestWritingTheSameThingTwiceStoresItOnce(t *testing.T) {
	store, pool := open(t)
	p := insert(t, store, 1)[0]
	attempt := domain.Attempt{ID: uuid(100), PaymentID: p.ID, Seq: 1, Provider: "alpha", State: domain.AttemptInitiating, CreatedAt: p.CreatedAt, UpdatedAt: p.CreatedAt}
	event := app.OutboxEvent{PaymentID: p.ID, Sequence: 1, EventID: uuid(200), Payload: []byte(`{"n": 1}`)}

	for round := 1; round <= 3; round++ {
		inTx(t, store, func(tx app.Tx) error {
			if fresh, err := tx.InsertPayment(ctx, newPayment(9, tx.Now()), "key-1", "other-hash"); err != nil || fresh {
				return fmt.Errorf("a second payment under key-1: fresh=%v, err=%w", fresh, err)
			}
			if err := tx.InsertAttempt(ctx, attempt); err != nil {
				return err
			}
			if err := tx.AppendHistory(ctx, p.ID, domain.HistoryEntry{Seq: 1, At: tx.Now(), Type: domain.TypeCreated, Detail: fmt.Sprint("round ", round)}); err != nil {
				return err
			}
			// The same sequence with another event id is the same event,
			// written by a step that ran twice.
			again := event
			again.EventID = uuid(200 + round - 1)
			if err := tx.AppendOutbox(ctx, again); err != nil {
				return err
			}
			fresh, err := tx.InsertInbox(ctx, "alpha:evt_1", p.ID)
			if err != nil || fresh != (round == 1) {
				return fmt.Errorf("inbox in round %d: fresh=%v, err=%w", round, fresh, err)
			}
			return nil
		})
	}

	var payments, attempts, history, outbox, inbox int
	var detail, eventID, payload string
	err := pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM payments.payment), (SELECT count(*) FROM payments.attempt),
		       (SELECT count(*) FROM payments.payment_event), (SELECT count(*) FROM payments.outbox),
		       (SELECT count(*) FROM payments.inbox),
		       (SELECT detail FROM payments.payment_event), (SELECT event_id::text FROM payments.outbox),
		       (SELECT payload::text FROM payments.outbox)`).
		Scan(&payments, &attempts, &history, &outbox, &inbox, &detail, &eventID, &payload)
	if err != nil {
		t.Fatal(err)
	}
	if payments != 1 || attempts != 1 || history != 1 || outbox != 1 || inbox != 1 {
		t.Errorf("stored %d payments, %d attempts, %d history entries, %d outbox rows, %d inbox rows; want 1 of each",
			payments, attempts, history, outbox, inbox)
	}
	if detail != "round 1" || eventID != uuid(200) {
		t.Errorf("the first write did not win: detail %q, event id %s", detail, eventID)
	}
	// The payload is kept byte for byte: the relay sends what was stored.
	if payload != `{"n": 1}` {
		t.Errorf("the payload came back as %s", payload)
	}
}

func TestSavingSomethingThatIsNotThereIsAnError(t *testing.T) {
	store, _ := open(t)
	now := time.Now()
	calls := map[string]func(tx app.Tx) error{
		"SavePayment": func(tx app.Tx) error { return tx.SavePayment(ctx, newPayment(1, now)) },
		"SaveAttempt": func(tx app.Tx) error {
			return tx.SaveAttempt(ctx, domain.Attempt{ID: uuid(1), State: domain.AttemptFailed, UpdatedAt: now})
		},
		"NoteInitiateCall": func(tx app.Tx) error { return tx.NoteInitiateCall(ctx, uuid(1)) },
	}
	for name, call := range calls {
		if err := store.InTx(ctx, call); err == nil || errors.Is(err, app.ErrUnavailable) {
			t.Errorf("%s on a missing row: %v; want an error that is not about availability", name, err)
		}
	}
	err := store.InTx(ctx, func(tx app.Tx) error { _, _, err := tx.LockPayment(ctx, uuid(1)); return err })
	if !errors.Is(err, app.ErrNotFound) {
		t.Errorf("LockPayment on a missing row: %v, want not found", err)
	}
}

func TestTwoCreatesWithOneKeyTheSecondWaitsAndSeesTheFirst(t *testing.T) {
	store, _ := open(t)
	firstInserted := make(chan struct{})
	secondDone := make(chan error, 1)
	release := make(chan struct{})

	go func() {
		<-firstInserted
		secondDone <- store.InTx(ctx, func(tx app.Tx) error {
			// Blocks on the unique index until the first transaction ends.
			fresh, err := tx.InsertPayment(ctx, newPayment(2, tx.Now()), "key-1", "hash")
			if err != nil || fresh {
				return fmt.Errorf("second insert: fresh=%v, err=%w", fresh, err)
			}
			p, _, found, err := tx.PaymentByKey(ctx, "key-1")
			if err != nil || !found || p.ID != uuid(1) {
				return fmt.Errorf("the second request reads %v, found=%v, err=%w", p.ID, found, err)
			}
			return nil
		})
	}()

	inTx(t, store, func(tx app.Tx) error {
		if fresh, err := tx.InsertPayment(ctx, newPayment(1, tx.Now()), "key-1", "hash"); err != nil || !fresh {
			return fmt.Errorf("first insert: fresh=%v, err=%w", fresh, err)
		}
		close(firstInserted)
		select {
		case err := <-secondDone:
			return fmt.Errorf("the second request did not wait for the first to commit: %w", err)
		case <-time.After(300 * time.Millisecond):
		}
		close(release)
		return nil
	})
	<-release
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the second request is stuck after the first committed")
	}
}

// A provider event and a worker that meet on one payment are put in line
// by the row lock: the second waits, and then reads what the first stored.
func TestASecondTransactionOnAPaymentWaitsAndSeesWhatTheFirstStored(t *testing.T) {
	store, _ := open(t)
	p := insert(t, store, 1)[0]
	firstHasTheRow := make(chan struct{})
	second := make(chan error, 1)

	go func() {
		<-firstHasTheRow
		second <- store.InTx(ctx, func(tx app.Tx) error {
			got, _, err := tx.LockPayment(ctx, p.ID)
			if err != nil {
				return err
			}
			if got.State != domain.PaymentProcessing || got.HistorySeq != 7 {
				return fmt.Errorf("the second transaction read state %s and history sequence %d: not what the first stored", got.State, got.HistorySeq)
			}
			return nil
		})
	}()

	inTx(t, store, func(tx app.Tx) error {
		got, _, err := tx.LockPayment(ctx, p.ID)
		if err != nil {
			return err
		}
		close(firstHasTheRow)
		select {
		case err := <-second:
			return fmt.Errorf("the second transaction did not wait for the row: %w", err)
		case <-time.After(300 * time.Millisecond):
		}
		got.State, got.HistorySeq, got.UpdatedAt = domain.PaymentProcessing, 7, tx.Now()
		return tx.SavePayment(ctx, got)
	})
	select {
	case err := <-second:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the second transaction is stuck after the first committed")
	}
}

func TestTheClaimSkipsARowThatIsLockedInsteadOfWaiting(t *testing.T) {
	store, _ := open(t)
	payments := insert(t, store, 2)
	holding, letGo := make(chan struct{}), make(chan struct{})
	held := make(chan error, 1)
	// Also when the test fails half way: the pool cannot close while the
	// transaction below is open.
	free := sync.OnceFunc(func() { close(letGo) })
	defer free()

	// A provider event holds the first payment's row.
	go func() {
		held <- store.InTx(ctx, func(tx app.Tx) error {
			if _, _, err := tx.LockPayment(ctx, payments[0].ID); err != nil {
				return err
			}
			close(holding)
			<-letGo
			return nil
		})
	}()
	<-holding

	start := time.Now()
	inTx(t, store, func(tx app.Tx) error {
		p, _, found, err := tx.ClaimDue(ctx, uuid(501), time.Minute)
		if err != nil || !found || p.ID != payments[1].ID {
			return fmt.Errorf("claimed %q (found=%v, err=%w), want the payment that is not locked", p.ID, found, err)
		}
		// Nothing else is free.
		if _, _, found, err := tx.ClaimDue(ctx, uuid(502), time.Minute); err != nil || found {
			return fmt.Errorf("a second claim: found=%v, err=%w", found, err)
		}
		return nil
	})
	if waited := time.Since(start); waited > 2*time.Second {
		t.Errorf("the claim took %s: it waited for the locked row", waited)
	}
	free()
	if err := <-held; err != nil {
		t.Fatal(err)
	}

	// Once the lock is gone the first payment is claimed; the second is
	// under a live claim and is not.
	inTx(t, store, func(tx app.Tx) error {
		p, _, found, err := tx.ClaimDue(ctx, uuid(503), time.Minute)
		if err != nil || !found || p.ID != payments[0].ID {
			return fmt.Errorf("claimed %q (found=%v, err=%w), want the first payment", p.ID, found, err)
		}
		if _, _, found, err := tx.ClaimDue(ctx, uuid(504), time.Minute); err != nil || found {
			return fmt.Errorf("a claim while both are claimed: found=%v, err=%w", found, err)
		}
		return nil
	})
}

func TestAClaimBelongsToItsTokenAndEndsByTheDatabaseClock(t *testing.T) {
	store, pool := open(t)
	p := insert(t, store, 1)[0]
	mine, other := uuid(501), uuid(502)

	inTx(t, store, func(tx app.Tx) error {
		_, _, found, err := tx.ClaimDue(ctx, mine, time.Minute)
		if err != nil || !found {
			return fmt.Errorf("claim: found=%v, err=%w", found, err)
		}
		return nil
	})
	var seconds float64
	if err := pool.QueryRow(ctx, `SELECT extract(epoch FROM claimed_until - now())::float8 FROM payments.payment`).Scan(&seconds); err != nil {
		t.Fatal(err)
	}
	if seconds < 55 || seconds > 60 {
		t.Errorf("the claim ends in %.1fs by the database clock, want about 60s", seconds)
	}

	err := store.InTx(ctx, func(tx app.Tx) error { _, _, err := tx.LockClaimed(ctx, p.ID, other, time.Minute); return err })
	if !errors.Is(err, app.ErrClaimLost) {
		t.Errorf("another token: %v, want a lost claim", err)
	}
	// Releasing with another token does nothing.
	inTx(t, store, func(tx app.Tx) error { return tx.ReleaseClaim(ctx, p.ID, other) })
	inTx(t, store, func(tx app.Tx) error {
		if _, _, found, err := tx.ClaimDue(ctx, other, time.Minute); err != nil || found {
			return fmt.Errorf("claimed a payment under a live claim: found=%v, err=%w", found, err)
		}
		return nil
	})

	// A claim that ran out, but that nobody took, is still its owner's.
	if _, err := pool.Exec(ctx, `UPDATE payments.payment SET claimed_until = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	inTx(t, store, func(tx app.Tx) error {
		_, _, err := tx.LockClaimed(ctx, p.ID, mine, time.Minute)
		return err
	})
	// The owner's release frees it for the next worker at once.
	inTx(t, store, func(tx app.Tx) error { return tx.ReleaseClaim(ctx, p.ID, mine) })
	inTx(t, store, func(tx app.Tx) error {
		if _, _, found, err := tx.ClaimDue(ctx, other, time.Minute); err != nil || !found {
			return fmt.Errorf("claim after the release: found=%v, err=%w", found, err)
		}
		return nil
	})
	err = store.InTx(ctx, func(tx app.Tx) error { _, _, err := tx.LockClaimed(ctx, p.ID, mine, time.Minute); return err })
	if !errors.Is(err, app.ErrClaimLost) {
		t.Errorf("the old owner after a takeover: %v, want a lost claim", err)
	}
}

func TestTheClaimTakesTheOldestDuePaymentAndLeavesWhatIsNotDue(t *testing.T) {
	store, pool := open(t)
	payments := insert(t, store, 3)
	set := func(n int, sql string) {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE payments.payment SET next_action_at = `+sql+` WHERE id = $1`, payments[n].ID); err != nil {
			t.Fatal(err)
		}
	}
	set(0, `now() + interval '1 hour'`)    // not due yet
	set(1, `now() - interval '1 minute'`)  // due
	set(2, `now() - interval '5 minutes'`) // due for longer

	var order []string
	for range 3 {
		inTx(t, store, func(tx app.Tx) error {
			p, _, found, err := tx.ClaimDue(ctx, uuid(501), time.Minute)
			if found {
				order = append(order, p.ID)
			}
			return err
		})
	}
	if want := []string{payments[2].ID, payments[1].ID}; !slices.Equal(order, want) {
		t.Errorf("claimed %v, want %v", order, want)
	}
}

// Many relays at once: every row leaves exactly once, and a payment's
// rows leave in the order of their sequence.
func TestManyRelaysSendEveryRowOnceAndInOrder(t *testing.T) {
	store, pool := open(t)
	const payments, perPayment, relays = 10, 6, 6
	stored := insert(t, store, payments)
	inTx(t, store, func(tx app.Tx) error {
		// Written interleaved, as they would be.
		for seq := 1; seq <= perPayment; seq++ {
			for i, p := range stored {
				e := app.OutboxEvent{PaymentID: p.ID, Sequence: int64(seq), EventID: uuid(1000 + i*100 + seq), Payload: []byte(`{}`)}
				if err := tx.AppendOutbox(ctx, e); err != nil {
					return err
				}
			}
		}
		return nil
	})

	var (
		mu       sync.Mutex
		sent     = map[string][]int64{} // per payment, the sequences in the order they left
		inFlight = map[string]int{}
		wg       sync.WaitGroup
	)
	for r := range relays {
		wg.Go(func() {
			token := uuid(500 + r)
			for idle := 0; idle < 5; {
				rows, err := store.ClaimOutbox(ctx, token, 3, time.Minute)
				if err != nil {
					t.Errorf("relay %d: claim: %v", r, err)
					return
				}
				if len(rows) == 0 {
					idle++
					time.Sleep(2 * time.Millisecond)
					continue
				}
				idle = 0
				var ids []int64
				mu.Lock()
				for _, row := range rows {
					ids = append(ids, row.ID)
					inFlight[row.PaymentID]++
					if inFlight[row.PaymentID] > 1 {
						t.Errorf("two rows of payment %s are on their way at once", row.PaymentID)
					}
				}
				mu.Unlock()
				time.Sleep(time.Millisecond) // the send
				mu.Lock()
				for _, row := range rows {
					sent[row.PaymentID] = append(sent[row.PaymentID], row.Sequence)
					inFlight[row.PaymentID]--
				}
				mu.Unlock()
				if n, err := store.MarkOutboxSent(ctx, token, ids); err != nil || n != int64(len(ids)) {
					t.Errorf("relay %d: marked %d of %d rows: %v", r, n, len(ids), err)
				}
			}
		})
	}
	wg.Wait()

	want := []int64{1, 2, 3, 4, 5, 6}
	for _, p := range stored {
		if !slices.Equal(sent[p.ID], want) {
			t.Errorf("payment %s: sequences left as %v, want %v", p.ID, sent[p.ID], want)
		}
	}
	stats, err := store.OutboxStats(ctx)
	if err != nil || stats.Pending != 0 || stats.OldestAge != 0 {
		t.Errorf("after the relays: %+v, %v", stats, err)
	}
	var unsent int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM payments.outbox WHERE sent_at IS NULL OR claim_token IS NOT NULL`).Scan(&unsent); err != nil || unsent != 0 {
		t.Errorf("%d rows are unsent or still claimed (%v)", unsent, err)
	}
}

func TestTheLedgerSharesTheStoresTransaction(t *testing.T) {
	store, _ := open(t)
	crash := errors.New("crash before the commit")
	transfer := ledger.Transfer{PaymentID: uuid(1), Kind: ledger.DepositSettle, ClientID: "acc-1", Provider: "alpha", AmountMinor: 500, Currency: "EUR"}

	err := store.InTx(ctx, func(tx app.Tx) error {
		if fresh, err := tx.InsertPayment(ctx, newPayment(1, tx.Now()), "key-1", "hash"); err != nil || !fresh {
			return fmt.Errorf("insert: fresh=%v, err=%w", fresh, err)
		}
		if posted, err := tx.Ledger().Post(ctx, transfer); err != nil || !posted {
			return fmt.Errorf("post: posted=%v, err=%w", posted, err)
		}
		return crash
	})
	if !errors.Is(err, crash) {
		t.Fatalf("got %v, want the crash", err)
	}
	if _, err := store.Payment(ctx, uuid(1)); !errors.Is(err, app.ErrNotFound) {
		t.Errorf("the payment survived the rollback: %v", err)
	}
	if balances, err := store.Ledger().Balances(ctx, "acc-1"); err != nil || len(balances) != 0 {
		t.Errorf("the transfer survived the rollback: %+v, %v", balances, err)
	}

	// A refusal by the ledger keeps its own meaning on the way out.
	err = store.InTx(ctx, func(tx app.Tx) error {
		hold := transfer
		hold.Kind, hold.Provider = ledger.WithdrawalHold, ""
		_, err := tx.Ledger().Post(ctx, hold)
		return err
	})
	if !errors.Is(err, ledger.ErrInsufficientFunds) || errors.Is(err, app.ErrUnavailable) {
		t.Errorf("a hold without funds: %v, want insufficient funds", err)
	}
}

func TestTheGaugeCountsPaymentsInReview(t *testing.T) {
	store, pool := open(t)
	payments := insert(t, store, 3)
	if n, err := store.NeedsReview(ctx); err != nil || n != 0 {
		t.Fatalf("got %d, %v", n, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE payments.payment SET state = 'NEEDS_REVIEW', next_action_at = NULL WHERE id = ANY($1::uuid[])`,
		[]string{payments[0].ID, payments[2].ID}); err != nil {
		t.Fatal(err)
	}
	if n, err := store.NeedsReview(ctx); err != nil || n != 2 {
		t.Errorf("got %d, %v; want 2", n, err)
	}
	if err := store.Ping(ctx); err != nil {
		t.Errorf("ping: %v", err)
	}
}
