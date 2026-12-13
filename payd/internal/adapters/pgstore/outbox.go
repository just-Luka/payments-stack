package pgstore

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/just-Luka/payments-stack/payd/internal/app"
)

const (
	// Only the earliest unsent row of a payment can be claimed (NOT
	// EXISTS), and only while no live claim is on it. So a payment has at
	// most one row on its way at any time, and its events leave in order,
	// with any number of relays. SKIP LOCKED makes relays that run at the
	// same instant take different rows instead of waiting.
	sqlClaimOutbox = `
		WITH head AS (
			SELECT o.id AS head_id
			FROM payments.outbox o
			WHERE o.sent_at IS NULL
			  AND (o.claimed_until IS NULL OR o.claimed_until < now())
			  AND NOT EXISTS (
			      SELECT 1
			      FROM payments.outbox earlier
			      WHERE earlier.payment_id = o.payment_id
			        AND earlier.sequence < o.sequence
			        AND earlier.sent_at IS NULL)
			ORDER BY o.id
			LIMIT $2
			FOR UPDATE OF o SKIP LOCKED
		)
		UPDATE payments.outbox
		SET claimed_until = now() + $3::interval, claim_token = $1
		FROM head
		WHERE id = head_id
		RETURNING id, event_id, payment_id, sequence, payload, created_at`

	// The token keeps a relay whose claim was taken over from marking a
	// row that the new owner is still sending.
	sqlMarkOutboxSent = `
		UPDATE payments.outbox
		SET sent_at = now(), claimed_until = NULL, claim_token = NULL
		WHERE id = ANY($2) AND claim_token = $1 AND sent_at IS NULL`

	sqlReleaseOutbox = `
		UPDATE payments.outbox
		SET claimed_until = NULL, claim_token = NULL
		WHERE id = ANY($2) AND claim_token = $1 AND sent_at IS NULL`

	sqlOutboxStats = `
		SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8
		FROM payments.outbox
		WHERE sent_at IS NULL`
)

// ClaimOutbox implements app.Outbox.
func (s *Store) ClaimOutbox(ctx context.Context, token string, limit int, ttl time.Duration) ([]app.OutboxRow, error) {
	rows, err := s.pool.Query(ctx, sqlClaimOutbox, token, limit, ttl)
	if err != nil {
		return nil, mapError(err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (app.OutboxRow, error) {
		var r app.OutboxRow
		err := row.Scan(&r.ID, &r.EventID, &r.PaymentID, &r.Sequence, &r.Payload, &r.CreatedAt)
		r.CreatedAt = r.CreatedAt.UTC()
		return r, err
	})
	if err != nil {
		return nil, mapError(err)
	}
	// An UPDATE returns its rows in no particular order.
	slices.SortFunc(out, func(a, b app.OutboxRow) int { return cmp.Compare(a.ID, b.ID) })
	return out, nil
}

// MarkOutboxSent implements app.Outbox.
func (s *Store) MarkOutboxSent(ctx context.Context, token string, ids []int64) (int64, error) {
	tag, err := s.pool.Exec(ctx, sqlMarkOutboxSent, token, ids)
	return tag.RowsAffected(), mapError(err)
}

// ReleaseOutbox implements app.Outbox.
func (s *Store) ReleaseOutbox(ctx context.Context, token string, ids []int64) error {
	_, err := s.pool.Exec(ctx, sqlReleaseOutbox, token, ids)
	return mapError(err)
}

// OutboxStats implements app.Outbox.
func (s *Store) OutboxStats(ctx context.Context) (app.OutboxStats, error) {
	var (
		stats   app.OutboxStats
		seconds float64
	)
	err := s.pool.QueryRow(ctx, sqlOutboxStats).Scan(&stats.Pending, &seconds)
	stats.OldestAge = time.Duration(seconds * float64(time.Second))
	return stats, mapError(err)
}
