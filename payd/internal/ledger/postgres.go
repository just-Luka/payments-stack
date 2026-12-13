package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ErrHoldNotOpen refuses a settlement or a release: a withdrawal's hold
// can be ended once, and only if the payment has one. Nothing was changed.
var ErrHoldNotOpen = errors.New("ledger: the payment has no hold, or its hold was settled or released already")

// DB is what the ledger needs from pgx. A transaction and a pool both fit.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Postgres is the ledger in PostgreSQL, schema "ledger".
type Postgres struct {
	db DB
}

// New returns a ledger that works inside tx. Its transfers commit or roll
// back with everything else the caller does in that transaction.
func New(tx pgx.Tx) *Postgres { return &Postgres{db: tx} }

// NewReader returns the read side of the ledger on any connection.
func NewReader(db DB) Reader { return &Postgres{db: db} }

const (
	// Accounts come into being on first use. An account that exists is
	// left alone, and not even locked.
	sqlEnsureAccount = `
		INSERT INTO ledger.account (owner_type, owner_id, kind, currency)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (owner_type, owner_id, kind, currency) DO NOTHING`

	// Both rows are locked by one statement, in ascending id. Every
	// transfer locks in this order, so two of them can wait for each
	// other only in one direction: no deadlock.
	sqlLockAccounts = `
		SELECT id, owner_type, owner_id, kind
		FROM ledger.account
		WHERE currency = $1
		  AND ((owner_type = $2 AND owner_id = $3 AND kind = $4)
		    OR (owner_type = $5 AND owner_id = $6 AND kind = $7))
		ORDER BY id
		FOR UPDATE`

	sqlTransfersOfPayment = `
		SELECT kind, from_account, to_account, amount_minor, currency
		FROM ledger.transfer
		WHERE payment_id = $1`

	// The condition is the guard against overdrawing; the CHECK
	// constraint on the table is the guard behind it. A provider's
	// clearing account may go below zero.
	sqlDebit = `
		UPDATE ledger.account
		SET balance_minor = balance_minor - $2, updated_at = now()
		WHERE id = $1
		  AND (owner_type = 'PROVIDER' OR balance_minor >= $2)`

	sqlCredit = `
		UPDATE ledger.account
		SET balance_minor = balance_minor + $2, updated_at = now()
		WHERE id = $1`

	sqlInsertTransfer = `
		INSERT INTO ledger.transfer (payment_id, kind, from_account, to_account, amount_minor, currency)
		VALUES ($1, $2, $3, $4, $5, $6)`

	sqlBalances = `
		SELECT currency,
		       coalesce(sum(balance_minor) FILTER (WHERE kind = 'available'), 0)::bigint,
		       coalesce(sum(balance_minor) FILTER (WHERE kind = 'held'), 0)::bigint
		FROM ledger.account
		WHERE owner_type = 'CLIENT' AND owner_id = $1
		GROUP BY currency
		ORDER BY currency`

	sqlTotals = `
		SELECT currency, sum(balance_minor)::bigint
		FROM ledger.account
		GROUP BY currency
		ORDER BY currency`
)

// Post implements Ledger.
//
// The order of the steps matters. Everything that can refuse the transfer
// comes before the first change, so a refusal leaves nothing half done
// even if the caller carries on with its transaction.
func (l *Postgres) Post(ctx context.Context, t Transfer) (bool, error) {
	from, to, err := t.Accounts()
	if err != nil {
		return false, err
	}

	first, second := from, to
	if second.Less(first) {
		first, second = second, first
	}
	for _, a := range []AccountRef{first, second} {
		if _, err := l.db.Exec(ctx, sqlEnsureAccount, a.OwnerType, a.OwnerID, a.Kind, a.Currency); err != nil {
			return false, fmt.Errorf("ledger: create account: %w", err)
		}
	}

	fromID, toID, err := l.lockAccounts(ctx, from, to)
	if err != nil {
		return false, err
	}

	// The accounts are locked, so no other transaction can add a transfer
	// of this payment between this check and the insert below.
	existing, err := l.transfersOf(ctx, t.PaymentID)
	if err != nil {
		return false, err
	}
	want := storedTransfer{kind: t.Kind, from: fromID, to: toID, amountMinor: t.AmountMinor, currency: t.Currency}
	if done, err := checkAgainst(existing, want); done || err != nil {
		return false, err
	}

	tag, err := l.db.Exec(ctx, sqlDebit, fromID, t.AmountMinor)
	if err != nil {
		return false, fmt.Errorf("ledger: debit: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, ErrInsufficientFunds
	}
	if _, err := l.db.Exec(ctx, sqlCredit, toID, t.AmountMinor); err != nil {
		return false, fmt.Errorf("ledger: credit: %w", err)
	}
	if _, err := l.db.Exec(ctx, sqlInsertTransfer, t.PaymentID, string(t.Kind), fromID, toID, t.AmountMinor, t.Currency); err != nil {
		return false, fmt.Errorf("ledger: record transfer: %w", err)
	}
	return true, nil
}

func (l *Postgres) lockAccounts(ctx context.Context, from, to AccountRef) (fromID, toID int64, err error) {
	rows, err := l.db.Query(ctx, sqlLockAccounts, from.Currency,
		from.OwnerType, from.OwnerID, from.Kind, to.OwnerType, to.OwnerID, to.Kind)
	if err != nil {
		return 0, 0, fmt.Errorf("ledger: lock accounts: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var ref AccountRef
		if err := rows.Scan(&id, &ref.OwnerType, &ref.OwnerID, &ref.Kind); err != nil {
			return 0, 0, fmt.Errorf("ledger: lock accounts: %w", err)
		}
		ref.Currency = from.Currency
		switch ref {
		case from:
			fromID = id
		case to:
			toID = id
		}
	}
	if err := rows.Err(); err != nil {
		return 0, 0, fmt.Errorf("ledger: lock accounts: %w", err)
	}
	if fromID == 0 || toID == 0 {
		return 0, 0, errors.New("ledger: an account is missing right after it was created")
	}
	return fromID, toID, nil
}

// storedTransfer is a transfer as the table holds it.
type storedTransfer struct {
	kind        Kind
	from, to    int64
	amountMinor int64
	currency    string
}

func (l *Postgres) transfersOf(ctx context.Context, paymentID string) ([]storedTransfer, error) {
	rows, err := l.db.Query(ctx, sqlTransfersOfPayment, paymentID)
	if err != nil {
		return nil, fmt.Errorf("ledger: read transfers: %w", err)
	}
	defer rows.Close()
	var out []storedTransfer
	for rows.Next() {
		var s storedTransfer
		var kind string
		if err := rows.Scan(&kind, &s.from, &s.to, &s.amountMinor, &s.currency); err != nil {
			return nil, fmt.Errorf("ledger: read transfers: %w", err)
		}
		s.kind = Kind(kind)
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ledger: read transfers: %w", err)
	}
	return out, nil
}

// checkAgainst compares a wanted transfer with the ones the payment has.
// done is true if the very same transfer is there already.
func checkAgainst(existing []storedTransfer, want storedTransfer) (done bool, err error) {
	var hold *storedTransfer
	decided := false
	for i, have := range existing {
		if have.kind == want.kind {
			if have != want {
				return false, ErrTransferMismatch
			}
			return true, nil
		}
		switch have.kind {
		case WithdrawalHold:
			hold = &existing[i]
		case WithdrawalSettle, WithdrawalRelease:
			decided = true
		}
	}
	if want.kind == WithdrawalSettle || want.kind == WithdrawalRelease {
		// What leaves the held account must be what this payment put
		// there, once. Without this a release after a settlement would
		// hand out another payment's held funds.
		if hold == nil || decided || hold.amountMinor != want.amountMinor || hold.to != want.from {
			return false, ErrHoldNotOpen
		}
	}
	return false, nil
}

// Balances implements Reader.
func (l *Postgres) Balances(ctx context.Context, clientID string) ([]Balance, error) {
	rows, err := l.db.Query(ctx, sqlBalances, clientID)
	if err != nil {
		return nil, fmt.Errorf("ledger: balances: %w", err)
	}
	defer rows.Close()
	var out []Balance
	for rows.Next() {
		var b Balance
		if err := rows.Scan(&b.Currency, &b.AvailableMinor, &b.HeldMinor); err != nil {
			return nil, fmt.Errorf("ledger: balances: %w", err)
		}
		out = append(out, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ledger: balances: %w", err)
	}
	return out, nil
}

// Totals implements Reader.
func (l *Postgres) Totals(ctx context.Context) ([]Total, error) {
	rows, err := l.db.Query(ctx, sqlTotals)
	if err != nil {
		return nil, fmt.Errorf("ledger: totals: %w", err)
	}
	defer rows.Close()
	var out []Total
	for rows.Next() {
		var t Total
		if err := rows.Scan(&t.Currency, &t.SumMinor); err != nil {
			return nil, fmt.Errorf("ledger: totals: %w", err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("ledger: totals: %w", err)
	}
	return out, nil
}
