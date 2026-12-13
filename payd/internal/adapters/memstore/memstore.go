// Package memstore keeps payments in memory, with the rules the PostgreSQL
// schema enforces: the unique keys, the check constraints, and the claims.
// It is the model of the real store for unit and property tests; nothing
// runs on it in production.
//
// Transactions run one at a time, which is stricter than PostgreSQL. A
// transaction that returns an error leaves no trace.
package memstore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
	"github.com/just-Luka/payments-stack/payd/internal/ledger"
)

// Store implements app.PaymentStore and app.Outbox.
type Store struct {
	mu    sync.Mutex
	clock app.Clock
	st    *state
}

// New returns an empty store. The clock plays the database clock.
func New(clock app.Clock) *Store {
	return &Store{clock: clock, st: &state{
		payments: map[string]paymentRow{},
		keys:     map[string]string{},
		attempts: map[string][]domain.Attempt{},
		history:  map[string][]domain.HistoryEntry{},
		inbox:    map[string]bool{},
		ledger:   ledger.NewMemory(),
	}}
}

type state struct {
	payments map[string]paymentRow
	keys     map[string]string // idempotency key → payment id
	attempts map[string][]domain.Attempt
	history  map[string][]domain.HistoryEntry
	inbox    map[string]bool
	outbox   []OutboxRow
	ledger   *ledger.Memory
}

type paymentRow struct {
	p            domain.Payment
	requestHash  string
	claimedUntil time.Time
	claimToken   string
}

// OutboxRow is one row of the outbox, for inspection.
type OutboxRow struct {
	app.OutboxRow
	ClaimedUntil time.Time
	ClaimToken   string
	Sent         bool
}

func (st *state) clone() *state {
	c := &state{
		payments: maps.Clone(st.payments),
		keys:     maps.Clone(st.keys),
		attempts: make(map[string][]domain.Attempt, len(st.attempts)),
		history:  make(map[string][]domain.HistoryEntry, len(st.history)),
		inbox:    maps.Clone(st.inbox),
		outbox:   slices.Clone(st.outbox),
		ledger:   st.ledger.Clone(),
	}
	for id, list := range st.attempts {
		c.attempts[id] = slices.Clone(list)
	}
	for id, list := range st.history {
		c.history[id] = slices.Clone(list)
	}
	return c
}

// now is the database clock. PostgreSQL keeps microseconds.
func (s *Store) now() time.Time { return s.clock.Now().UTC().Truncate(time.Microsecond) }

// InTx implements app.PaymentStore.
func (s *Store) InTx(_ context.Context, fn func(tx app.Tx) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	before := s.st.clone()
	if err := fn(&tx{st: s.st, now: s.now()}); err != nil {
		s.st = before
		return err
	}
	return nil
}

// Payment implements app.PaymentStore.
func (s *Store) Payment(_ context.Context, id string) (app.PaymentDetails, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, ok := s.st.payments[id]
	if !ok {
		return app.PaymentDetails{}, app.ErrNotFound
	}
	return app.PaymentDetails{
		Payment:  row.p,
		Attempts: slices.Clone(s.st.attempts[id]),
		History:  slices.Clone(s.st.history[id]),
	}, nil
}

// Ledger implements app.PaymentStore.
func (s *Store) Ledger() ledger.Reader { return lockedReader{s} }

// lockedReader reads the ledger between transactions, never inside one.
type lockedReader struct{ s *Store }

func (r lockedReader) Balances(ctx context.Context, clientID string) ([]ledger.Balance, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	return r.s.st.ledger.Balances(ctx, clientID)
}

func (r lockedReader) Totals(ctx context.Context) ([]ledger.Total, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	return r.s.st.ledger.Totals(ctx)
}

// NeedsReview implements app.PaymentStore.
func (s *Store) NeedsReview(context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, row := range s.st.payments {
		if row.p.State == domain.PaymentNeedsReview {
			n++
		}
	}
	return n, nil
}

// Ping implements app.PaymentStore.
func (s *Store) Ping(context.Context) error { return nil }

// --- outbox ------------------------------------------------------------------

// ClaimOutbox implements app.Outbox.
func (s *Store) ClaimOutbox(_ context.Context, token string, limit int, ttl time.Duration) ([]app.OutboxRow, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	var out []app.OutboxRow
	blocked := map[string]bool{} // payments whose earliest unsent row was seen
	for i := range s.st.outbox {
		row := &s.st.outbox[i]
		if row.Sent || len(out) >= limit {
			continue
		}
		// Rows are in id order, and a payment's sequences rise with the
		// ids. So the first unsent row of a payment is its earliest.
		if blocked[row.PaymentID] {
			continue
		}
		blocked[row.PaymentID] = true
		if !row.ClaimedUntil.IsZero() && !row.ClaimedUntil.Before(now) {
			continue
		}
		row.ClaimedUntil, row.ClaimToken = now.Add(ttl), token
		out = append(out, row.OutboxRow)
	}
	return out, nil
}

// MarkOutboxSent implements app.Outbox.
func (s *Store) MarkOutboxSent(_ context.Context, token string, ids []int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for i := range s.st.outbox {
		row := &s.st.outbox[i]
		if !row.Sent && row.ClaimToken == token && slices.Contains(ids, row.ID) {
			row.Sent, row.ClaimedUntil, row.ClaimToken = true, time.Time{}, ""
			n++
		}
	}
	return n, nil
}

// ReleaseOutbox implements app.Outbox.
func (s *Store) ReleaseOutbox(_ context.Context, token string, ids []int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.st.outbox {
		row := &s.st.outbox[i]
		if !row.Sent && row.ClaimToken == token && slices.Contains(ids, row.ID) {
			row.ClaimedUntil, row.ClaimToken = time.Time{}, ""
		}
	}
	return nil
}

// OutboxStats implements app.Outbox.
func (s *Store) OutboxStats(context.Context) (app.OutboxStats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var stats app.OutboxStats
	now := s.now()
	for _, row := range s.st.outbox {
		if row.Sent {
			continue
		}
		if stats.Pending == 0 {
			stats.OldestAge = now.Sub(row.CreatedAt)
		}
		stats.Pending++
	}
	return stats, nil
}

// --- inspection, for tests ---------------------------------------------------

// Dump is everything the store holds.
type Dump struct {
	Payments  []domain.Payment // ordered by id
	Attempts  map[string][]domain.Attempt
	History   map[string][]domain.HistoryEntry
	Outbox    []OutboxRow
	Accounts  []ledger.AccountState
	Transfers []ledger.TransferState
}

// Dump returns a copy of everything the store holds.
func (s *Store) Dump() Dump {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.st.clone()
	d := Dump{
		Attempts:  c.attempts,
		History:   c.history,
		Outbox:    c.outbox,
		Accounts:  c.ledger.Accounts(),
		Transfers: c.ledger.Transfers(),
	}
	for _, row := range c.payments {
		d.Payments = append(d.Payments, row.p)
	}
	slices.SortFunc(d.Payments, func(a, b domain.Payment) int { return cmp.Compare(a.ID, b.ID) })
	return d
}

// --- one transaction ---------------------------------------------------------

type tx struct {
	st  *state
	now time.Time
}

func (t *tx) Now() time.Time     { return t.now }
func (t *tx) Ledger() app.Ledger { return t.st.ledger }

func (t *tx) InsertPayment(_ context.Context, p domain.Payment, key, requestHash string) (bool, error) {
	if _, taken := t.st.keys[key]; taken {
		return false, nil
	}
	if _, exists := t.st.payments[p.ID]; exists {
		return false, fmt.Errorf("memstore: payment %s exists", p.ID)
	}
	if err := checkPayment(p); err != nil {
		return false, err
	}
	t.st.keys[key] = p.ID
	t.st.payments[p.ID] = paymentRow{p: p, requestHash: requestHash}
	return true, nil
}

func (t *tx) PaymentByKey(_ context.Context, key string) (domain.Payment, string, bool, error) {
	id, ok := t.st.keys[key]
	if !ok {
		return domain.Payment{}, "", false, nil
	}
	row := t.st.payments[id]
	return row.p, row.requestHash, true, nil
}

func (t *tx) LockPayment(_ context.Context, id string) (domain.Payment, []domain.Attempt, error) {
	row, ok := t.st.payments[id]
	if !ok {
		return domain.Payment{}, nil, app.ErrNotFound
	}
	return row.p, slices.Clone(t.st.attempts[id]), nil
}

func (t *tx) ClaimDue(_ context.Context, token string, ttl time.Duration) (domain.Payment, []domain.Attempt, bool, error) {
	var due []paymentRow
	for _, row := range t.st.payments {
		next := row.p.NextActionAt
		free := row.claimedUntil.IsZero() || row.claimedUntil.Before(t.now)
		if !next.IsZero() && !next.After(t.now) && free {
			due = append(due, row)
		}
	}
	if len(due) == 0 {
		return domain.Payment{}, nil, false, nil
	}
	first := slices.MinFunc(due, func(a, b paymentRow) int {
		return cmp.Or(a.p.NextActionAt.Compare(b.p.NextActionAt), cmp.Compare(a.p.ID, b.p.ID))
	})
	first.claimedUntil, first.claimToken = t.now.Add(ttl), token
	t.st.payments[first.p.ID] = first
	return first.p, slices.Clone(t.st.attempts[first.p.ID]), true, nil
}

func (t *tx) LockClaimed(_ context.Context, id, token string, ttl time.Duration) (domain.Payment, []domain.Attempt, error) {
	row, ok := t.st.payments[id]
	if !ok || row.claimToken != token {
		return domain.Payment{}, nil, app.ErrClaimLost
	}
	row.claimedUntil = t.now.Add(ttl)
	t.st.payments[id] = row
	return row.p, slices.Clone(t.st.attempts[id]), nil
}

func (t *tx) ReleaseClaim(_ context.Context, id, token string) error {
	if row, ok := t.st.payments[id]; ok && row.claimToken == token {
		row.claimedUntil, row.claimToken = time.Time{}, ""
		t.st.payments[id] = row
	}
	return nil
}

func (t *tx) SavePayment(_ context.Context, p domain.Payment) error {
	row, ok := t.st.payments[p.ID]
	if !ok {
		return fmt.Errorf("memstore: no payment %s", p.ID)
	}
	if err := checkPayment(p); err != nil {
		return err
	}
	// Only what the state machine may change is taken over.
	row.p.State, row.p.FailureCode = p.State, p.FailureCode
	row.p.NextActionAt, row.p.UpdatedAt = p.NextActionAt, p.UpdatedAt
	row.p.EventSeq, row.p.HistorySeq = p.EventSeq, p.HistorySeq
	t.st.payments[p.ID] = row
	return nil
}

// checkPayment holds the CHECK constraints of payments.payment.
func checkPayment(p domain.Payment) error {
	switch {
	case p.State.Final() != p.NextActionAt.IsZero():
		return errors.New("memstore: check payment_scheduled_unless_final")
	case p.FailureCode != "" && p.State != domain.PaymentFailed:
		return errors.New("memstore: check payment_failure_code_only_when_failed")
	case p.AmountMinor <= 0:
		return errors.New("memstore: check amount_minor")
	}
	return nil
}

func (t *tx) InsertAttempt(_ context.Context, a domain.Attempt) error {
	if _, ok := t.st.payments[a.PaymentID]; !ok {
		return fmt.Errorf("memstore: no payment %s", a.PaymentID)
	}
	for _, others := range t.st.attempts {
		if slices.ContainsFunc(others, func(have domain.Attempt) bool { return have.ID == a.ID }) {
			return nil // the same attempt again
		}
	}
	list := slices.Clone(t.st.attempts[a.PaymentID])
	for _, have := range list {
		if have.Seq == a.Seq || have.Provider == a.Provider {
			return errors.New("memstore: unique attempt_payment_seq or attempt_payment_provider")
		}
	}
	list = append(list, a)
	if err := checkOneNotFailed(list); err != nil {
		return err
	}
	t.st.attempts[a.PaymentID] = list
	return nil
}

func (t *tx) SaveAttempt(_ context.Context, a domain.Attempt) error {
	list := slices.Clone(t.st.attempts[a.PaymentID])
	i := slices.IndexFunc(list, func(have domain.Attempt) bool { return have.ID == a.ID })
	if i < 0 {
		return fmt.Errorf("memstore: no attempt %s", a.ID)
	}
	// Only what the state machine may change is taken over.
	list[i].State, list[i].ProviderRef, list[i].FailureCode = a.State, a.ProviderRef, a.FailureCode
	list[i].InitiateTries, list[i].StatusTries, list[i].UpdatedAt = a.InitiateTries, a.StatusTries, a.UpdatedAt
	if err := checkOneNotFailed(list); err != nil {
		return err
	}
	t.st.attempts[a.PaymentID] = list
	return nil
}

// checkOneNotFailed is the partial unique index attempt_one_not_failed.
func checkOneNotFailed(list []domain.Attempt) error {
	n := 0
	for _, a := range list {
		if a.State != domain.AttemptFailed {
			n++
		}
	}
	if n > 1 {
		return errors.New("memstore: unique attempt_one_not_failed")
	}
	return nil
}

func (t *tx) NoteInitiateCall(_ context.Context, attemptID string) error {
	for paymentID, list := range t.st.attempts {
		if i := slices.IndexFunc(list, func(a domain.Attempt) bool { return a.ID == attemptID }); i >= 0 {
			list = slices.Clone(list)
			list[i].InitiateCalls++
			t.st.attempts[paymentID] = list
			return nil
		}
	}
	return fmt.Errorf("memstore: no attempt %s", attemptID)
}

func (t *tx) AppendHistory(_ context.Context, paymentID string, h domain.HistoryEntry) error {
	list := t.st.history[paymentID]
	if slices.ContainsFunc(list, func(have domain.HistoryEntry) bool { return have.Seq == h.Seq }) {
		return nil
	}
	t.st.history[paymentID] = append(slices.Clone(list), h)
	return nil
}

func (t *tx) AppendOutbox(_ context.Context, e app.OutboxEvent) error {
	for _, row := range t.st.outbox {
		if row.PaymentID == e.PaymentID && row.Sequence == e.Sequence {
			return nil
		}
	}
	t.st.outbox = append(t.st.outbox, OutboxRow{OutboxRow: app.OutboxRow{
		ID:        int64(len(t.st.outbox) + 1),
		EventID:   e.EventID,
		PaymentID: e.PaymentID,
		Sequence:  e.Sequence,
		Payload:   slices.Clone(e.Payload),
		CreatedAt: t.now,
	}})
	return nil
}

func (t *tx) InsertInbox(_ context.Context, eventID, _ string) (bool, error) {
	if t.st.inbox[eventID] {
		return false, nil
	}
	t.st.inbox[eventID] = true
	return true, nil
}
