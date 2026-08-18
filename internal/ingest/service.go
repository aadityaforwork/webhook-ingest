// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// recordingTimeout bounds one detached recording job.
const recordingTimeout = 30 * time.Second

// maxConcurrentRecordings bounds how many recording jobs run at once, so a
// burst of deliveries cannot exhaust the database pool.
const maxConcurrentRecordings = 64

// ErrShuttingDown is returned once Shutdown has started. Callers should turn
// it into a non-2xx response so the provider redelivers to the next process.
var ErrShuttingDown = errors.New("ingest: service is shutting down")

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger

	// mu guards closed, which stops new work from being registered once the
	// drain has begun. work counts everything Shutdown has to wait for.
	mu     sync.Mutex
	closed bool
	work   sync.WaitGroup

	// slots is a counting semaphore over in-progress recording jobs.
	slots chan struct{}
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{
		store: s,
		cache: c,
		rdb:   rdb,
		log:   log,
		slots: make(chan struct{}, maxConcurrentRecordings),
	}
}

// WarmStats loads the durable aggregates into the in-memory cache.
//
// The cache is process memory and starts empty, while account_stats holds the
// real totals, so without this a restarted process serves zeros for every
// account that has not called since it came up.
func (s *Service) WarmStats(ctx context.Context) error {
	durable, err := s.store.AllAccountStats(ctx)
	if err != nil {
		return err
	}

	seed := make(map[string]stats.AccountStats, len(durable))
	for accountID, st := range durable {
		seed[accountID] = stats.AccountStats{
			CallCount:        st.CallCount,
			TotalDurationSec: st.TotalDurationSec,
		}
	}
	s.cache.Seed(seed)

	s.log.Info("warmed stats cache", "accounts", len(seed))
	return nil
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	if !s.begin() {
		return ErrShuttingDown
	}
	defer s.work.Done()

	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	// One transaction decides whether this delivery counts, so a redelivery
	// cannot double-apply anything and a failure cannot half-apply it.
	counted, err := s.store.RecordDelivery(ctx, rec)
	if err != nil {
		return err
	}
	if !counted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}

	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		s.startRecordingWork(ctx, rec)
	}

	return nil
}

// startRecordingWork runs processRecording outside the request's lifetime.
//
// The job keeps the request context's values but not its cancellation: the
// server cancels r.Context() as soon as the handler returns, which would kill
// the work we just detached. It gets its own deadline instead.
//
// Only Ingest calls this, and Ingest holds a work unit of its own, so Add here
// cannot race a Wait that has already returned.
func (s *Service) startRecordingWork(ctx context.Context, rec store.Event) {
	workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordingTimeout)

	s.work.Add(1)
	go func() {
		defer s.work.Done()
		defer cancel()

		select {
		case s.slots <- struct{}{}:
			defer func() { <-s.slots }()
		case <-workCtx.Done():
			s.log.Error("recording work gave up waiting for a slot",
				"event_id", rec.EventID, "call_id", rec.CallID, "err", workCtx.Err())
			return
		}

		if err := s.processRecording(workCtx, rec); err != nil {
			s.log.Error("process recording",
				"event_id", rec.EventID, "call_id", rec.CallID, "err", err)
		}
	}()
}

// begin registers one unit of work, reporting false once the drain has begun.
func (s *Service) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return false
	}
	s.work.Add(1)
	return true
}

// Shutdown refuses further deliveries and waits for accepted work to finish,
// giving up if ctx expires first. It is safe to call more than once.
func (s *Service) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()

	drained := make(chan struct{})
	go func() {
		s.work.Wait()
		close(drained)
	}()

	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	time.Sleep(recordingWork)
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
