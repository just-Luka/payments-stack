//go:build integration

package pgstore_test

import (
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/just-Luka/payments-stack/payd/internal/adapters/pgstore"
	"github.com/just-Luka/payments-stack/payd/migrations"
)

// The saga runner asks for the oldest due payment all the time, and it
// asks a table in which nearly every payment is final. The numbers below
// build such a table.
const (
	planPayments = 200_000 // all payments
	planOpen     = 2_000   // of them not final: they wait for their next action
	planDue      = 20      // of those, due now
)

// TestTheClaimQueryIsAnsweredFromItsIndex checks that the claim finds its
// payment through the partial index payment_due and never reads the
// table from end to end. Run it with -v to see the plan with the index
// and, for comparison, the plan without it.
func TestTheClaimQueryIsAnsweredFromItsIndex(t *testing.T) {
	pool := server.Database(t, migrations.Apply)

	// The open payments are the newest rows, as they are in a table that
	// has grown over time.
	_, err := pool.Exec(ctx, `
		INSERT INTO payments.payment (
			id, account_id, direction, amount_minor, currency, method, instrument_token,
			state, idempotency_key, request_hash, created_at, updated_at, deadline_at, next_action_at)
		SELECT gen_random_uuid(), 'acc_' || (n % 5000), 'DEPOSIT', 1000 + n % 9000, 'EUR', 'CARD', 'tok_ok_' || n,
		       CASE WHEN n > $1 - $2 THEN 'PROCESSING' ELSE 'COMPLETED' END,
		       'key-' || n, 'hash', now() - interval '1 hour', now(), now() + interval '15 minutes',
		       CASE WHEN n > $1 - $3 THEN now() - (($1 - n + 1) * interval '1 second')
		            WHEN n > $1 - $2 THEN now() + ((1 + n % 60) * interval '1 minute')
		       END
		FROM generate_series(1, $1::int) AS n`, planPayments, planOpen, planDue)
	if err != nil {
		t.Fatalf("fill the table: %v", err)
	}
	// Fresh statistics for the planner; the vacuum also sets the hint
	// bits, so the plans below do not count that one-time work.
	if _, err := pool.Exec(ctx, `VACUUM (ANALYZE) payments.payment`); err != nil {
		t.Fatalf("vacuum: %v", err)
	}

	// Each plan is taken twice and the second one is kept: it shows the
	// query on a warm cache, which is how the runner meets it.
	explainClaim(t, pool, false)
	with := explainClaim(t, pool, false)
	explainClaim(t, pool, true)
	without := explainClaim(t, pool, true)
	t.Logf("%d payments, %d of them open, %d due\n\nwith the index payment_due:\n%s\n\nwithout it:\n%s",
		planPayments, planOpen, planDue, with, without)

	if !strings.Contains(with, "payment_due") {
		t.Error("the claim query does not use the index payment_due")
	}
	if strings.Contains(with, "Seq Scan") {
		t.Error("the claim query reads a table from end to end although the index is there")
	}
	// Without this the two checks above would prove nothing: the planner
	// has to need the index on a table of this shape.
	if !strings.Contains(without, "Seq Scan") {
		t.Error("without the index the plan has no sequential scan: the comparison says nothing")
	}
}

// explainClaim runs the claim query under EXPLAIN (ANALYZE, BUFFERS) and
// returns the plan. The query really runs, so the transaction is rolled
// back: the claim it took is gone again, and so is the dropped index.
func explainClaim(t *testing.T, pool *pgxpool.Pool, dropIndex bool) string {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if dropIndex {
		if _, err := tx.Exec(ctx, `DROP INDEX payments.payment_due`); err != nil {
			t.Fatalf("drop the index: %v", err)
		}
	}
	rows, err := tx.Query(ctx, `EXPLAIN (ANALYZE, BUFFERS) `+pgstore.ClaimDueSQL,
		"00000000-0000-4000-8000-000000000001", time.Minute)
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatalf("explain: %v", err)
	}
	return strings.Join(lines, "\n")
}
