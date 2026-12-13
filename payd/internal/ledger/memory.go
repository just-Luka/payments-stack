package ledger

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sync"
)

// Memory is the ledger in memory, with the same rules as the PostgreSQL
// one. Unit and property tests use it as the model of the real ledger.
type Memory struct {
	mu        sync.Mutex
	accounts  []AccountState // the account with id n is at index n-1
	byRef     map[AccountRef]int64
	transfers []TransferState
}

// AccountState is one account and its balance, for inspection.
type AccountState struct {
	ID           int64
	Ref          AccountRef
	BalanceMinor int64
}

// TransferState is one stored transfer, for inspection.
type TransferState struct {
	PaymentID   string
	Kind        Kind
	From, To    int64
	AmountMinor int64
	Currency    string
}

// NewMemory returns an empty ledger.
func NewMemory() *Memory {
	return &Memory{byRef: make(map[AccountRef]int64)}
}

// Clone returns an independent copy. A caller that plays a transaction
// keeps one to go back to.
func (m *Memory) Clone() *Memory {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := &Memory{
		accounts:  slices.Clone(m.accounts),
		byRef:     make(map[AccountRef]int64, len(m.byRef)),
		transfers: slices.Clone(m.transfers),
	}
	for ref, id := range m.byRef {
		c.byRef[ref] = id
	}
	return c
}

// Post implements Ledger. A refused transfer leaves nothing behind, like
// one whose transaction is rolled back.
func (m *Memory) Post(_ context.Context, t Transfer) (posted bool, err error) {
	from, to, err := t.Accounts()
	if err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	known := len(m.accounts)
	defer func() {
		if err != nil {
			for _, created := range m.accounts[known:] {
				delete(m.byRef, created.Ref)
			}
			m.accounts = m.accounts[:known]
		}
	}()
	fromID, toID := m.ensure(from), m.ensure(to)
	var existing []storedTransfer
	for _, have := range m.transfers {
		if have.PaymentID == t.PaymentID {
			existing = append(existing, storedTransfer{
				kind: have.Kind, from: have.From, to: have.To, amountMinor: have.AmountMinor, currency: have.Currency,
			})
		}
	}
	want := storedTransfer{kind: t.Kind, from: fromID, to: toID, amountMinor: t.AmountMinor, currency: t.Currency}
	if done, err := checkAgainst(existing, want); done || err != nil {
		return false, err
	}

	debit, credit := &m.accounts[fromID-1], &m.accounts[toID-1]
	if debit.Ref.OwnerType == OwnerClient && debit.BalanceMinor < t.AmountMinor {
		return false, ErrInsufficientFunds
	}
	// PostgreSQL refuses a balance beyond bigint; so does the model.
	if debit.BalanceMinor < math.MinInt64+t.AmountMinor || credit.BalanceMinor > math.MaxInt64-t.AmountMinor {
		return false, ErrInvalidTransfer
	}
	debit.BalanceMinor -= t.AmountMinor
	credit.BalanceMinor += t.AmountMinor
	m.transfers = append(m.transfers, TransferState{
		PaymentID: t.PaymentID, Kind: t.Kind, From: fromID, To: toID, AmountMinor: t.AmountMinor, Currency: t.Currency,
	})
	return true, nil
}

func (m *Memory) ensure(ref AccountRef) int64 {
	if id, ok := m.byRef[ref]; ok {
		return id
	}
	id := int64(len(m.accounts) + 1)
	m.accounts = append(m.accounts, AccountState{ID: id, Ref: ref})
	m.byRef[ref] = id
	return id
}

// Balances implements Reader.
func (m *Memory) Balances(_ context.Context, clientID string) ([]Balance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byCurrency := map[string]*Balance{}
	for _, a := range m.accounts {
		if a.Ref.OwnerType != OwnerClient || a.Ref.OwnerID != clientID {
			continue
		}
		b := byCurrency[a.Ref.Currency]
		if b == nil {
			b = &Balance{Currency: a.Ref.Currency}
			byCurrency[a.Ref.Currency] = b
		}
		if a.Ref.Kind == AccountAvailable {
			b.AvailableMinor = a.BalanceMinor
		} else {
			b.HeldMinor = a.BalanceMinor
		}
	}
	out := make([]Balance, 0, len(byCurrency))
	for _, b := range byCurrency {
		out = append(out, *b)
	}
	slices.SortFunc(out, func(a, b Balance) int { return cmp.Compare(a.Currency, b.Currency) })
	return out, nil
}

// Totals implements Reader.
func (m *Memory) Totals(context.Context) ([]Total, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	sums := map[string]int64{}
	for _, a := range m.accounts {
		sums[a.Ref.Currency] += a.BalanceMinor
	}
	out := make([]Total, 0, len(sums))
	for currency, sum := range sums {
		out = append(out, Total{Currency: currency, SumMinor: sum})
	}
	slices.SortFunc(out, func(a, b Total) int { return cmp.Compare(a.Currency, b.Currency) })
	return out, nil
}

// Accounts returns every account, ordered by id.
func (m *Memory) Accounts() []AccountState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.accounts)
}

// Transfers returns every transfer, in the order they were made.
func (m *Memory) Transfers() []TransferState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.transfers)
}
