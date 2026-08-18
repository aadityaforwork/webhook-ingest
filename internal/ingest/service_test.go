package ingest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/ingest"
	"github.com/convin/webhook-ingest/internal/store"
	"github.com/convin/webhook-ingest/internal/testutil"
)

// eventJSON builds a well-formed call-completion payload.
func eventJSON(eventID, callID, accountID string) string {
	return fmt.Sprintf(`{
	  "event_id":      %q,
	  "call_id":       %q,
	  "account_id":    %q,
	  "status":        "completed",
	  "duration_sec":  143,
	  "recording_url": "https://recordings.example.com/%s.wav",
	  "occurred_at":   "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID, callID)
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestWebhookStoresEventAndCall(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	exists, err := st.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected the event to be stored")
	}

	var gotAccount string
	row := st.Pool().QueryRow(ctx, `SELECT account_id FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&gotAccount); err != nil {
		t.Fatalf("expected a call record for %s: %v", callID, err)
	}
	if gotAccount != accountID {
		t.Fatalf("call belongs to %q, want %q", gotAccount, accountID)
	}
}

func TestDuplicateDeliveryIsIgnored(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	for i := 0; i < 3; i++ {
		if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, resp.StatusCode)
		}
	}

	var n int
	row := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n != 1 {
		t.Fatalf("stored %d copies of %s, want 1", n, eventID)
	}
}

// recordingProcessed polls until the call's recording is flagged, or gives up.
func recordingProcessed(t *testing.T, st *store.Store, callID string, within time.Duration) bool {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(within)

	for {
		var processed bool
		row := st.Pool().QueryRow(ctx,
			`SELECT recording_processed FROM calls WHERE call_id = $1`, callID)
		if err := row.Scan(&processed); err != nil {
			t.Fatalf("scan recording_processed: %v", err)
		}
		if processed {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestRecordingIsMarkedProcessed(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	if !recordingProcessed(t, st, callID, 3*time.Second) {
		t.Fatal("recording_processed is still false 3s after a successful ingest")
	}
}

// A deploy sends SIGTERM while recordings are still being processed. Draining
// that work is the service's job, so Shutdown must not return until it is done.
func TestShutdownDrainsInFlightRecordings(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	const deliveries = 5
	for i := 0; i < deliveries; i++ {
		evt := ingest.Event{
			EventID:      fmt.Sprintf("%s_%d", eventID, i),
			CallID:       fmt.Sprintf("%s_%d", callID, i),
			AccountID:    accountID,
			Status:       "completed",
			DurationSec:  10,
			RecordingURL: fmt.Sprintf("https://recordings.example.com/%d.wav", i),
			OccurredAt:   time.Now().UTC(),
		}
		if err := svc.Ingest(ctx, evt); err != nil {
			t.Fatalf("Ingest %d: %v", i, err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := svc.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	for i := 0; i < deliveries; i++ {
		id := fmt.Sprintf("%s_%d", callID, i)
		var processed bool
		row := st.Pool().QueryRow(ctx,
			`SELECT recording_processed FROM calls WHERE call_id = $1`, id)
		if err := row.Scan(&processed); err != nil {
			t.Fatalf("scan %s: %v", id, err)
		}
		if !processed {
			t.Fatalf("%s: recording work was dropped by shutdown", id)
		}
	}
}

// Once the drain has started, a late delivery must be refused rather than
// silently dropped, so the provider retries it against the next process.
func TestIngestAfterShutdownIsRefused(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	if err := svc.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	err := svc.Ingest(ctx, ingest.Event{
		EventID:     eventID,
		CallID:      callID,
		AccountID:   accountID,
		Status:      "completed",
		DurationSec: 10,
		OccurredAt:  time.Now().UTC(),
	})
	if !errors.Is(err, ingest.ErrShuttingDown) {
		t.Fatalf("got %v, want ErrShuttingDown", err)
	}

	exists, err := st.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if exists {
		t.Fatal("a refused delivery must not have been stored")
	}
}

// accountStatsBody is the decoded GET /accounts/{id}/stats response.
type accountStatsBody struct {
	AccountID        string `json:"account_id"`
	CallCount        int64  `json:"call_count"`
	TotalDurationSec int64  `json:"total_duration_sec"`
}

func getAccountStats(t *testing.T, baseURL, accountID string) accountStatsBody {
	t.Helper()

	resp, err := http.Get(baseURL + "/accounts/" + accountID + "/stats")
	if err != nil {
		t.Fatalf("get stats: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var got accountStatsBody
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	return got
}

// The provider delivers at least once and retries on its own schedule, so the
// same event_id can be in flight several times at once. Exactly one of those
// deliveries may count.
//
// This drives the service directly rather than over HTTP: connection setup
// jitter is milliseconds and the window being tested is microseconds, so an
// HTTP fan-out hides the race instead of exposing it.
func TestConcurrentRedeliveriesCountOnce(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	const (
		deliveries  = 16
		durationSec = 143
	)
	evt := ingest.Event{
		EventID:     eventID,
		CallID:      callID,
		AccountID:   accountID,
		Status:      "completed",
		DurationSec: durationSec,
		OccurredAt:  time.Date(2026, 8, 13, 9, 12, 0, 0, time.UTC),
	}

	testutil.WarmPool(t, st, deliveries)

	errs := make([]error, deliveries)

	var start sync.WaitGroup
	var done sync.WaitGroup
	start.Add(1)
	for i := 0; i < deliveries; i++ {
		done.Add(1)
		go func(i int) {
			defer done.Done()
			start.Wait()
			errs[i] = svc.Ingest(ctx, evt)
		}(i)
	}
	start.Done()
	done.Wait()

	for i, err := range errs {
		if err != nil {
			t.Errorf("delivery %d: %v", i, err)
		}
	}

	var storedEvents, storedCalls int
	if err := st.Pool().QueryRow(ctx,
		`SELECT count(*) FROM events WHERE event_id = $1`, eventID).Scan(&storedEvents); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if err := st.Pool().QueryRow(ctx,
		`SELECT count(*) FROM calls WHERE call_id = $1`, callID).Scan(&storedCalls); err != nil {
		t.Fatalf("count calls: %v", err)
	}
	if storedEvents != 1 {
		t.Errorf("stored %d copies of the event, want 1", storedEvents)
	}
	if storedCalls != 1 {
		t.Errorf("stored %d call records, want 1", storedCalls)
	}

	durable, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if durable.CallCount != 1 || durable.TotalDurationSec != durationSec {
		t.Errorf("account_stats row: got %+v, want CallCount=1 TotalDurationSec=%d",
			durable, durationSec)
	}

	if cached := svc.Stats(accountID); cached.CallCount != 1 || cached.TotalDurationSec != durationSec {
		t.Errorf("in-memory stats: got %+v, want CallCount=1 TotalDurationSec=%d",
			cached, durationSec)
	}
}

// Sequential redeliveries are the common case, and a regression here would be
// invisible in the event count alone.
func TestSequentialRedeliveriesCountOnce(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	for i := 0; i < 3; i++ {
		if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, resp.StatusCode)
		}
	}

	durable, err := st.AccountStats(ctx, accountID)
	if err != nil {
		t.Fatalf("AccountStats: %v", err)
	}
	if durable.CallCount != 1 || durable.TotalDurationSec != 143 {
		t.Errorf("account_stats row: got %+v, want CallCount=1 TotalDurationSec=143", durable)
	}

	if cached := getAccountStats(t, srv.URL, accountID); cached.CallCount != 1 {
		t.Errorf("stats endpoint: got CallCount=%d, want 1", cached.CallCount)
	}
}

// The stats endpoint reads process memory, which starts empty. A restarted
// process has to load the durable aggregates or it reports zeros for every
// account that has not called since the deploy.
func TestStatsAreWarmedAfterRestart(t *testing.T) {
	svc, st := testutil.NewService(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	const durationSec = 143
	if err := svc.Ingest(ctx, ingest.Event{
		EventID:     eventID,
		CallID:      callID,
		AccountID:   accountID,
		Status:      "completed",
		DurationSec: durationSec,
		OccurredAt:  time.Date(2026, 8, 13, 9, 12, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("Ingest: %v", err)
	}

	// A second service over the same database stands in for the next process.
	restarted, _ := testutil.NewService(t)

	if got := restarted.Stats(accountID); got.CallCount != 0 {
		t.Fatalf("a fresh service should start with an empty cache, got %+v", got)
	}
	if err := restarted.WarmStats(ctx); err != nil {
		t.Fatalf("WarmStats: %v", err)
	}

	got := restarted.Stats(accountID)
	if got.CallCount != 1 || got.TotalDurationSec != durationSec {
		t.Fatalf("after warming: got %+v, want CallCount=1 TotalDurationSec=%d",
			got, durationSec)
	}
}
