package testkit

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// PostgresImage is the image the rest of the project runs.
const PostgresImage = "postgres:18.7-alpine"

// Postgres is one PostgreSQL server in a container. Tests share the
// server and take a database each, so they cannot see each other's rows.
type Postgres struct {
	container *postgres.PostgresContainer
	adminURL  string
	databases atomic.Int64
}

// StartPostgres starts the server. The caller stops it with Stop, also
// when a later step of its set-up fails.
func StartPostgres(ctx context.Context) (*Postgres, error) {
	var container *postgres.PostgresContainer
	err := retryStart(ctx, func() error {
		c, err := postgres.Run(ctx, PostgresImage,
			postgres.WithDatabase("postgres"),
			postgres.WithUsername("test"),
			postgres.WithPassword("test"),
			postgres.BasicWaitStrategies(),
			// The data lives in memory and is never synced: these databases
			// are thrown away. PostgreSQL 18 keeps its data below
			// /var/lib/postgresql, one level above where older images had it.
			testcontainers.WithTmpfs(map[string]string{"/var/lib/postgresql": "rw"}),
			testcontainers.WithCmdArgs("-c", "synchronous_commit=off", "-c", "full_page_writes=off"),
		)
		if err != nil {
			// Whatever a failed try created is removed before the next one.
			_ = testcontainers.TerminateContainer(c)
			return err
		}
		container = c
		return nil
	})
	p := &Postgres{container: container}
	if err != nil {
		return p, fmt.Errorf("testkit: start postgres: %w", err)
	}
	p.adminURL, err = container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return p, fmt.Errorf("testkit: postgres address: %w", err)
	}
	return p, nil
}

// Stop removes the container. It is safe on a server that failed to start.
func (p *Postgres) Stop(ctx context.Context) error {
	if p == nil || p.container == nil {
		return nil
	}
	return testcontainers.TerminateContainer(p.container, testcontainers.StopContext(ctx))
}

// poolSize is enough for tests that race fifty requests against each
// other, and well below what the server accepts.
const poolSize = 16

// Database gives a test its own empty database, lets migrate build the
// schema and returns a pool on it. The pool is closed and the database
// dropped when the test ends.
func (p *Postgres) Database(tb testing.TB, migrate func(context.Context, *pgxpool.Pool) error) *pgxpool.Pool {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	name := fmt.Sprintf("test_%d", p.databases.Add(1))
	if err := p.admin(ctx, "CREATE DATABASE "+name); err != nil {
		tb.Fatalf("testkit: create database: %v", err)
	}

	u, err := url.Parse(p.adminURL)
	if err != nil {
		tb.Fatalf("testkit: postgres address: %v", err)
	}
	u.Path = "/" + name
	query := u.Query()
	query.Set("pool_max_conns", strconv.Itoa(poolSize))
	u.RawQuery = query.Encode()

	pool, err := pgxpool.New(ctx, u.String())
	if err != nil {
		tb.Fatalf("testkit: pool: %v", err)
	}
	tb.Cleanup(func() {
		pool.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		// FORCE: a test may have left a connection of its own behind.
		if err := p.admin(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			tb.Errorf("testkit: drop database: %v", err)
		}
	})
	if migrate != nil {
		if err := migrate(ctx, pool); err != nil {
			tb.Fatalf("testkit: migrate: %v", err)
		}
	}
	return pool
}

// admin runs one statement on the server's own database.
func (p *Postgres) admin(ctx context.Context, sql string) error {
	conn, err := pgx.Connect(ctx, p.adminURL)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()
	_, err = conn.Exec(ctx, sql)
	return err
}
