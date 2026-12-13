// Package migrations holds the database schema as numbered SQL files and
// applies the ones a database does not have yet.
package migrations

import (
	"context"
	"embed"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed *.sql
var files embed.FS

// lockKey is the advisory lock that lets one instance migrate at a time.
// The number has no meaning; it only has to be the same everywhere.
const lockKey = 7_420_251_201

// Apply runs every file that is not recorded in schema_migration, in the
// order of the file names, each in its own transaction together with its
// record. Instances that start together wait for each other on the lock;
// the later ones then find nothing left to do.
func Apply(ctx context.Context, pool *pgxpool.Pool) error {
	return pool.AcquireFunc(ctx, func(conn *pgxpool.Conn) error {
		// The lock belongs to this one connection, so it must also be
		// given back on it. If the process dies, the server frees it.
		if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockKey); err != nil {
			return fmt.Errorf("migrations: lock: %w", err)
		}
		defer func() { _, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, lockKey) }()

		if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS public.schema_migration (
			name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
			return fmt.Errorf("migrations: bookkeeping table: %w", err)
		}
		names, err := fs.Glob(files, "*.sql") // sorted by name
		if err != nil {
			return err
		}
		for _, name := range names {
			if err := applyOne(ctx, conn, name); err != nil {
				return fmt.Errorf("migrations: %s: %w", name, err)
			}
		}
		return nil
	})
}

func applyOne(ctx context.Context, conn *pgxpool.Conn, name string) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		var applied bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM public.schema_migration WHERE name = $1)`, name).Scan(&applied); err != nil || applied {
			return err
		}
		sql, err := files.ReadFile(name)
		if err != nil {
			return err
		}
		// With no arguments pgx sends the text as it is, so one file can
		// hold many statements.
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO public.schema_migration (name) VALUES ($1)`, name)
		return err
	})
}
