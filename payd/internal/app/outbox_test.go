package app_test

import (
	"slices"
	"testing"
	"time"

	"github.com/just-Luka/payments-stack/payd/internal/app"
	"github.com/just-Luka/payments-stack/payd/internal/domain"
)

const (
	relayA = "00000000-0000-4000-a000-00000000000a"
	relayB = "00000000-0000-4000-a000-00000000000b"
)

func (f *fixture) claim(token string, limit int) []app.OutboxRow {
	f.t.Helper()
	rows, err := f.env.outbox.ClaimOutbox(ctx, token, limit, time.Minute)
	if err != nil {
		f.t.Fatalf("claim outbox: %v", err)
	}
	return rows
}

func sequences(rows []app.OutboxRow, paymentID string) []int64 {
	var out []int64
	for _, row := range rows {
		if row.PaymentID == paymentID {
			out = append(out, row.Sequence)
		}
	}
	return out
}

func TestOutboxGivesOutOneRowPerPaymentInOrder(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		// Two payments with three events each.
		p := f.create(domain.Deposit, "acc_1", 100)
		q := f.create(domain.Deposit, "acc_2", 200)
		f.drain()
		f.apply(f.eventFor(p, f.live(p.ID), "SUCCEEDED"))
		f.apply(f.eventFor(q, f.live(q.ID), "SUCCEEDED"))

		// The first claim gets the first event of each payment and no more,
		// however many rows it asks for.
		first := f.claim(relayA, 100)
		if len(first) != 2 || !slices.Equal(sequences(first, p.ID), []int64{1}) || !slices.Equal(sequences(first, q.ID), []int64{1}) {
			t.Fatalf("the first claim got %+v, want sequence 1 of each payment", first)
		}
		if !slices.IsSortedFunc(first, func(a, b app.OutboxRow) int { return int(a.ID - b.ID) }) {
			t.Error("the claimed rows are not oldest first")
		}
		// While those are on their way, nothing of these payments can be claimed.
		if other := f.claim(relayB, 100); len(other) != 0 {
			t.Fatalf("a second relay got %+v while the first rows were not sent", other)
		}

		// p's row is acknowledged, q's is not.
		pRow, qRow := first[0], first[1]
		if pRow.PaymentID != p.ID {
			pRow, qRow = qRow, pRow
		}
		if n, err := f.env.outbox.MarkOutboxSent(ctx, relayA, []int64{pRow.ID}); err != nil || n != 1 {
			t.Fatalf("mark sent: %d, %v", n, err)
		}
		// q's row is still claimed: only p's next event comes out.
		next := f.claim(relayB, 100)
		if len(next) != 1 || !slices.Equal(sequences(next, p.ID), []int64{2}) {
			t.Fatalf("after p's first event was sent the claim got %+v, want p's sequence 2 only", next)
		}

		// The relay gives q's row back: it can be claimed again at once,
		// and it is still the first of q.
		if err := f.env.outbox.ReleaseOutbox(ctx, relayA, []int64{qRow.ID}); err != nil {
			t.Fatal(err)
		}
		again := f.claim(relayA, 100)
		if len(again) != 1 || again[0].ID != qRow.ID {
			t.Fatalf("after the release the claim got %+v, want q's first row again", again)
		}
	})
}

func TestOutboxClaimsRunOutAndOnlyTheOwnerCanMarkARow(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		f.create(domain.Deposit, "acc_1", 100)
		rows := f.claim(relayA, 10)
		if len(rows) != 1 {
			t.Fatalf("claimed %+v", rows)
		}
		id := []int64{rows[0].ID}

		// Another relay can neither mark nor release what it does not hold.
		if n, err := f.env.outbox.MarkOutboxSent(ctx, relayB, id); err != nil || n != 0 {
			t.Fatalf("a relay marked a row it does not hold: %d, %v", n, err)
		}
		if err := f.env.outbox.ReleaseOutbox(ctx, relayB, id); err != nil {
			t.Fatal(err)
		}
		if got := f.claim(relayB, 10); len(got) != 0 {
			t.Fatalf("a relay released a row it does not hold: %+v", got)
		}

		// Relay A dies. After the claim has run out, B takes the row.
		f.env.pass(time.Minute + time.Second)
		taken := f.claim(relayB, 10)
		if len(taken) != 1 || taken[0].ID != rows[0].ID || taken[0].EventID != rows[0].EventID {
			t.Fatalf("after the claim ran out B got %+v", taken)
		}
		// A comes back to life and reports success: too late, the row is
		// B's now. (The event may be published twice; it has one event_id.)
		if n, err := f.env.outbox.MarkOutboxSent(ctx, relayA, id); err != nil || n != 0 {
			t.Fatalf("the old owner marked the row: %d, %v", n, err)
		}
		if n, err := f.env.outbox.MarkOutboxSent(ctx, relayB, id); err != nil || n != 1 {
			t.Fatalf("the new owner could not mark the row: %d, %v", n, err)
		}
		// Sent is sent: marking again changes nothing, and nothing is left.
		if n, _ := f.env.outbox.MarkOutboxSent(ctx, relayB, id); n != 0 {
			t.Error("a sent row was marked again")
		}
		if got := f.claim(relayA, 10); len(got) != 0 {
			t.Fatalf("a sent row was claimed again: %+v", got)
		}
	})
}

func TestOutboxLimitAndBacklog(t *testing.T) {
	everywhere(t, func(t *testing.T, f *fixture) {
		for i := 0; i < 5; i++ {
			f.create(domain.Deposit, "acc_1", 100)
		}
		stats, err := f.env.outbox.OutboxStats(ctx)
		if err != nil || stats.Pending != 5 || stats.OldestAge < 0 {
			t.Fatalf("backlog %+v, %v", stats, err)
		}
		f.env.pass(90 * time.Second)
		stats, err = f.env.outbox.OutboxStats(ctx)
		if err != nil || stats.OldestAge < 90*time.Second || stats.OldestAge > 5*time.Minute {
			t.Fatalf("after 90 s the oldest row is %v old, %v", stats.OldestAge, err)
		}

		if got := f.claim(relayA, 2); len(got) != 2 {
			t.Fatalf("a claim limited to 2 got %d rows", len(got))
		}
		if got := f.claim(relayB, 100); len(got) != 3 {
			t.Fatalf("the rest is %d rows, want 3", len(got))
		}
		// Claimed is not sent: the backlog is unchanged.
		if stats, _ := f.env.outbox.OutboxStats(ctx); stats.Pending != 5 {
			t.Errorf("claimed rows left the backlog: %d pending", stats.Pending)
		}
		if got := f.claim(relayA, 0); len(got) != 0 {
			t.Errorf("a claim of nothing got %d rows", len(got))
		}
	})
}
