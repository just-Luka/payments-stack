// Package ledger keeps the money: accounts with balances, and the transfers
// that changed them. It is a two-sided transfer ledger. Every transfer
// takes an amount from one account and gives it to another, so all
// balances of one currency always add up to zero.
//
// The package has its own database schema and its own SQL. The rest of the
// service reaches it only through the Ledger interface.
package ledger

import (
	"context"
	"errors"
	"fmt"
)

// Kind says what a transfer is for. A payment has at most one transfer of
// each kind; that is what makes asking twice move money once.
type Kind string

// The transfer kinds.
const (
	// DepositSettle: provider clearing → client available.
	DepositSettle Kind = "DEPOSIT_SETTLE"
	// WithdrawalHold: client available → client held.
	WithdrawalHold Kind = "WITHDRAWAL_HOLD"
	// WithdrawalSettle: client held → provider clearing.
	WithdrawalSettle Kind = "WITHDRAWAL_SETTLE"
	// WithdrawalRelease: client held → client available.
	WithdrawalRelease Kind = "WITHDRAWAL_RELEASE"
)

// Transfer is one movement of money for one payment.
type Transfer struct {
	PaymentID string
	Kind      Kind
	// ClientID is the client account the money belongs to.
	ClientID string
	// Provider names the clearing account. Set for the two settle kinds.
	Provider    string
	AmountMinor int64
	Currency    string
}

// Balance is what one client has in one currency.
type Balance struct {
	Currency       string
	AvailableMinor int64
	HeldMinor      int64
}

// Total is the sum of every balance in one currency. It is zero unless
// the ledger is broken.
type Total struct {
	Currency string
	SumMinor int64
}

// Errors of the ledger.
var (
	// ErrInsufficientFunds: the client account does not cover the debit.
	// Nothing was changed.
	ErrInsufficientFunds = errors.New("ledger: insufficient funds")
	// ErrTransferMismatch: the payment already has a transfer of this
	// kind, but with other accounts or another amount. Nothing was changed.
	ErrTransferMismatch = errors.New("ledger: a transfer of this kind exists for the payment with other data")
	// ErrInvalidTransfer: the transfer is not well formed.
	ErrInvalidTransfer = errors.New("ledger: invalid transfer")
)

// Reader is the part of the ledger that only looks.
type Reader interface {
	// Balances returns what a client has, one entry per currency, ordered
	// by currency. A client the ledger has never seen has no entries.
	Balances(ctx context.Context, clientID string) ([]Balance, error)

	// Totals returns the sum of all balances per currency, ordered by
	// currency. Every sum must be zero.
	Totals(ctx context.Context) ([]Total, error)
}

// Ledger moves money. An implementation bound to a database transaction
// takes part in it: the transfer commits or rolls back with the caller's
// other changes.
type Ledger interface {
	Reader

	// Post makes one transfer. It reports false, and moves nothing, if
	// the payment already has this transfer. It returns
	// ErrInsufficientFunds, and moves nothing, if a client account would
	// go below zero.
	Post(ctx context.Context, t Transfer) (posted bool, err error)
}

// Owner types and account kinds, as stored.
const (
	OwnerClient   = "CLIENT"
	OwnerProvider = "PROVIDER"

	AccountAvailable = "available"
	AccountHeld      = "held"
	AccountClearing  = "clearing"
)

// AccountRef names one account.
type AccountRef struct {
	OwnerType string
	OwnerID   string
	Kind      string
	Currency  string
}

// Less orders accounts by their names. Accounts are created in this order,
// so that two transactions that both create the same two accounts cannot
// wait for each other.
func (a AccountRef) Less(b AccountRef) bool {
	switch {
	case a.OwnerType != b.OwnerType:
		return a.OwnerType < b.OwnerType
	case a.OwnerID != b.OwnerID:
		return a.OwnerID < b.OwnerID
	case a.Kind != b.Kind:
		return a.Kind < b.Kind
	}
	return a.Currency < b.Currency
}

// Accounts checks a transfer and returns the account it takes from and the
// account it gives to. Both implementations of the ledger use it, so the
// table of kinds exists once.
func (t Transfer) Accounts() (from, to AccountRef, err error) {
	if t.PaymentID == "" || t.ClientID == "" || t.Currency == "" {
		return from, to, fmt.Errorf("%w: payment, client and currency are required", ErrInvalidTransfer)
	}
	if t.AmountMinor <= 0 {
		return from, to, fmt.Errorf("%w: the amount must be greater than 0", ErrInvalidTransfer)
	}
	available := AccountRef{OwnerClient, t.ClientID, AccountAvailable, t.Currency}
	held := AccountRef{OwnerClient, t.ClientID, AccountHeld, t.Currency}
	clearing := AccountRef{OwnerProvider, t.Provider, AccountClearing, t.Currency}

	switch t.Kind {
	case DepositSettle:
		from, to = clearing, available
	case WithdrawalHold:
		from, to = available, held
	case WithdrawalSettle:
		from, to = held, clearing
	case WithdrawalRelease:
		from, to = held, available
	default:
		return from, to, fmt.Errorf("%w: unknown kind %q", ErrInvalidTransfer, t.Kind)
	}
	if (t.Kind == DepositSettle || t.Kind == WithdrawalSettle) && t.Provider == "" {
		return from, to, fmt.Errorf("%w: %s needs a provider", ErrInvalidTransfer, t.Kind)
	}
	return from, to, nil
}
