// Package testutil provides shared setup for tests that need Postgres.
package testutil

import (
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/convin/webhook-ingest/internal/config"
	"github.com/convin/webhook-ingest/internal/httpapi"
	"github.com/convin/webhook-ingest/internal/ingest"
	"github.com/convin/webhook-ingest/internal/redisclient"
	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// IDs returns event, call, and account identifiers unique to this test, and
// removes any rows owned by them before the test runs and again afterwards.
//
// `go test ./...` runs package test binaries in parallel against one shared
// database, so tests must never truncate shared tables. Every row carries an
// account_id, so deleting by account removes exactly this test's data and
// nothing else.
func IDs(t *testing.T, s *store.Store) (eventID, callID, accountID string) {
	t.Helper()
	base := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	eventID, callID, accountID = "evt_"+base, "call_"+base, "acc_"+base

	clean := func() {
		ctx := context.Background()
		for _, table := range []string{"events", "calls", "account_stats"} {
			if _, err := s.Pool().Exec(ctx,
				"DELETE FROM "+table+" WHERE account_id = $1", accountID); err != nil {
				t.Fatalf("clean %s: %v", table, err)
			}
		}
	}
	clean()
	t.Cleanup(clean)

	return eventID, callID, accountID
}

// NewStore opens a store against the configured database and closes it
// when the test finishes.
func NewStore(t *testing.T) *store.Store {
	t.Helper()
	cfg := config.Load()
	s, err := store.New(context.Background(), cfg.PostgresDSN, cfg.DBMaxConns)
	if err != nil {
		t.Fatalf("connect to postgres (is `docker compose up` running?): %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

// NewService builds a Service against the configured Postgres and Redis, for
// tests that need to drive ingestion directly rather than over HTTP.
func NewService(t *testing.T) (*ingest.Service, *store.Store) {
	t.Helper()
	cfg := config.Load()

	s := NewStore(t)

	rdb, err := redisclient.New(context.Background(), cfg.RedisAddr)
	if err != nil {
		t.Fatalf("connect to redis (is `docker compose up` running?): %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	return ingest.New(s, stats.NewCache(), rdb, DiscardLogger()), s
}

// NewServer starts an in-process HTTP server backed by the configured
// Postgres and Redis, and returns it alongside the store for assertions.
func NewServer(t *testing.T) (*httptest.Server, *store.Store) {
	t.Helper()

	svc, s := NewService(t)

	srv := httptest.NewServer(httpapi.NewRouter(svc, DiscardLogger()))
	t.Cleanup(srv.Close)
	return srv, s
}

// DiscardLogger returns a logger that throws its output away.
func DiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// WarmPool opens n pooled connections and hands them straight back.
//
// A cold pgxpool creates connections one at a time, so concurrent callers end
// up queued behind connection setup rather than racing each other. Tests that
// need genuine concurrency have to pay that cost up front.
func WarmPool(t *testing.T, s *store.Store, n int) {
	t.Helper()
	ctx := context.Background()

	conns := make([]*pgxpool.Conn, 0, n)
	for i := 0; i < n; i++ {
		c, err := s.Pool().Acquire(ctx)
		if err != nil {
			t.Fatalf("acquire connection %d of %d: %v", i+1, n, err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		c.Release()
	}
}
