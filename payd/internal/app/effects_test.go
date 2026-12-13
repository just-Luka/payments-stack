package app_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/apptest"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

// everything is all a store holds about payments and money.
type everything struct {
	Payments  []app.PaymentDetails
	Accounts  []ledger.AccountState
	Transfers []ledger.TransferState
	Outbox    []app.OutboxRow
}

func (f *fixture) everything() everything {
	f.t.Helper()
	var all everything
	for _, id := range f.env.paymentIDs() {
		all.Payments = append(all.Payments, f.get(id))
	}
	all.Accounts, all.Transfers = f.env.ledger()
	all.Outbox = f.env.outboxRows()
	return all
}

// Every effect of the state machine is written under a key of its own: a
// transfer under (payment, kind), an attempt under its id, a history entry
// and a payment event under the payment's sequence, a provider event under
// its event id. A step that runs twice, after a crash or a lost claim, so
// writes each of them once. Here every effect is written again by hand,
// with the same key and other content, and nothing may change.
func TestEveryEffectWrittenAgainChangesNothing(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		// One payment of each kind, far enough to have used every effect:
		// a completed deposit, a settled withdrawal, a released one.
		f.fund("acc_1", 10000)
		settled := f.create(domain.Withdrawal, "acc_1", 3000)
		f.drain()
		settledAttempt := f.live(settled.ID)
		settledEvent := f.eventFor(settled, settledAttempt, "SUCCEEDED")
		if got := f.apply(settledEvent); got != app.EventApplied {
			t.Fatalf("the success event was %s", got)
		}
		f.gateway.ScriptInitiate("alpha", apptest.DeclinedFinal("card_declined"))
		released := f.create(domain.Withdrawal, "acc_1", 2000)
		f.drain()
		f.wantState(settled.ID, domain.PaymentCompleted)
		f.wantState(released.ID, domain.PaymentFailed)
		f.wantTransfers(settled.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_SETTLE")
		f.wantTransfers(released.ID, "WITHDRAWAL_HOLD", "WITHDRAWAL_RELEASE")
		var deposit domain.Payment
		for _, id := range f.env.paymentIDs() {
			if p := f.get(id).Payment; p.Direction == domain.Deposit {
				deposit = p
			}
		}
		// Read before the transactions below: the store in memory runs one
		// transaction at a time and a read would wait for ever inside one.
		sequences := f.get(settled.ID).Payment
		before := f.everything()

		transfer := func(p domain.Payment, kind ledger.Kind, provider string) ledger.Transfer {
			return ledger.Transfer{PaymentID: p.ID, Kind: kind, ClientID: p.AccountID, Provider: provider, AmountMinor: p.AmountMinor, Currency: p.Currency}
		}
		again := map[string]func(tx app.Tx) error{
			"settle deposit": func(tx app.Tx) error {
				return notPosted(tx.Ledger().Post(ctx, transfer(deposit, ledger.DepositSettle, "alpha")))
			},
			"hold funds": func(tx app.Tx) error {
				return notPosted(tx.Ledger().Post(ctx, transfer(settled, ledger.WithdrawalHold, "")))
			},
			"settle withdrawal": func(tx app.Tx) error {
				return notPosted(tx.Ledger().Post(ctx, transfer(settled, ledger.WithdrawalSettle, "alpha")))
			},
			"release hold": func(tx app.Tx) error {
				return notPosted(tx.Ledger().Post(ctx, transfer(released, ledger.WithdrawalRelease, "")))
			},
			"create attempt": func(tx app.Tx) error {
				a := settledAttempt
				a.State, a.RoutingReason, a.ProviderRef = domain.AttemptInitiating, "written again", ""
				return tx.InsertAttempt(ctx, a)
			},
			"record history": func(tx app.Tx) error {
				for seq := int64(1); seq <= sequences.HistorySeq; seq++ {
					h := domain.HistoryEntry{Seq: seq, At: tx.Now(), Type: "written.again", Detail: "written again"}
					if err := tx.AppendHistory(ctx, settled.ID, h); err != nil {
						return err
					}
				}
				return nil
			},
			"emit payment event": func(tx app.Tx) error {
				for seq := int64(1); seq <= sequences.EventSeq; seq++ {
					e := app.OutboxEvent{EventID: app.RandomIDs{}.NewID(), PaymentID: settled.ID, Sequence: seq, Payload: []byte(`{"written":"again"}`)}
					if err := tx.AppendOutbox(ctx, e); err != nil {
						return err
					}
				}
				return nil
			},
			"provider event": func(tx app.Tx) error {
				fresh, err := tx.InsertInbox(ctx, settledEvent.EventID, settled.ID)
				if err == nil && fresh {
					err = errors.New("the inbox took an event id a second time")
				}
				return err
			},
			"create payment": func(tx app.Tx) error {
				p := settled
				p.ID, p.AmountMinor = app.RandomIDs{}.NewID(), 1
				// The fixture's keys: the third request it made for this account.
				inserted, err := tx.InsertPayment(ctx, p, "key-acc_1-2", "another hash")
				if err == nil && inserted {
					err = errors.New("a second payment was stored under a used key")
				}
				return err
			},
		}
		for name, write := range again {
			if err := f.env.store.InTx(ctx, write); err != nil {
				t.Errorf("%s, again: %v", name, err)
			}
			if after := f.everything(); !reflect.DeepEqual(after, before) {
				t.Fatalf("%s, written again, changed what is stored:\nbefore %+v\nafter  %+v", name, before, after)
			}
		}

		// The other way out of a hold is closed for good, in both directions.
		for name, tr := range map[string]ledger.Transfer{
			"release after a settlement": transfer(settled, ledger.WithdrawalRelease, ""),
			"settlement after a release": transfer(released, ledger.WithdrawalSettle, "alpha"),
		} {
			err := f.env.store.InTx(ctx, func(tx app.Tx) error {
				_, err := tx.Ledger().Post(ctx, tr)
				return err
			})
			if !errors.Is(err, ledger.ErrHoldNotOpen) {
				t.Errorf("%s: %v, want a refusal", name, err)
			}
		}
		if after := f.everything(); !reflect.DeepEqual(after, before) {
			t.Fatalf("a refused transfer changed what is stored:\nbefore %+v\nafter  %+v", before, after)
		}
		f.wantBalance("acc_1", 7000, 0)
	})
}

// notPosted turns "the ledger moved money again" into an error.
func notPosted(posted bool, err error) error {
	if err != nil {
		return err
	}
	if posted {
		return errors.New("the ledger moved the money a second time")
	}
	return nil
}
