package stats_test

import (
	"fmt"
	"sync"
	"testing"

	"github.com/convin/webhook-ingest/internal/stats"
)

func TestCacheRecordAccumulates(t *testing.T) {
	c := stats.NewCache()

	c.Record("acc_1", 30)
	c.Record("acc_1", 12)
	c.Record("acc_2", 5)

	got := c.Get("acc_1")
	if got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("acc_1: got %+v, want CallCount=2 TotalDurationSec=42", got)
	}

	other := c.Get("acc_2")
	if other.CallCount != 1 || other.TotalDurationSec != 5 {
		t.Fatalf("acc_2: got %+v, want CallCount=1 TotalDurationSec=5", other)
	}
}

func TestCacheGetUnknownAccountIsZero(t *testing.T) {
	c := stats.NewCache()
	if got := c.Get("nobody"); got.CallCount != 0 || got.TotalDurationSec != 0 {
		t.Fatalf("got %+v, want zero value", got)
	}
}

// Record is called from every in-flight webhook handler at once, so
// concurrent calls must not lose increments.
func TestCacheRecordIsConcurrencySafe(t *testing.T) {
	const (
		writers          = 8
		perWriter        = 500
		durationSec      = 3
		wantCallCount    = int64(writers * perWriter)
		wantTotalSeconds = wantCallCount * durationSec
	)

	c := stats.NewCache()
	done := make(chan struct{})

	go func() {
		for {
			select {
			case <-done:
				return
			default:
				c.Get("acc_shared")
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				c.Record("acc_shared", durationSec)
			}
		}()
	}
	wg.Wait()
	close(done)

	got := c.Get("acc_shared")
	if got.CallCount != wantCallCount || got.TotalDurationSec != wantTotalSeconds {
		t.Fatalf("got %+v, want CallCount=%d TotalDurationSec=%d",
			got, wantCallCount, wantTotalSeconds)
	}
}

// Distinct accounts hit the map itself rather than one account's counters.
func TestCacheRecordConcurrentAccounts(t *testing.T) {
	const accounts = 16

	c := stats.NewCache()

	var wg sync.WaitGroup
	for i := 0; i < accounts; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			c.Record(fmt.Sprintf("acc_%d", n), n)
		}(i)
	}
	wg.Wait()

	for i := 0; i < accounts; i++ {
		got := c.Get(fmt.Sprintf("acc_%d", i))
		if got.CallCount != 1 || got.TotalDurationSec != int64(i) {
			t.Fatalf("acc_%d: got %+v, want CallCount=1 TotalDurationSec=%d", i, got, i)
		}
	}
}

func TestCacheSeedReplacesContents(t *testing.T) {
	c := stats.NewCache()
	c.Record("acc_stale", 99)

	c.Seed(map[string]stats.AccountStats{
		"acc_1": {CallCount: 4, TotalDurationSec: 120},
		"acc_2": {CallCount: 1, TotalDurationSec: 7},
	})

	if got := c.Get("acc_1"); got.CallCount != 4 || got.TotalDurationSec != 120 {
		t.Errorf("acc_1: got %+v, want CallCount=4 TotalDurationSec=120", got)
	}
	if got := c.Get("acc_stale"); got.CallCount != 0 {
		t.Errorf("acc_stale: got %+v, want the seeded state to replace it", got)
	}

	// Seeded accounts must still accumulate on top of the loaded totals.
	c.Record("acc_2", 3)
	if got := c.Get("acc_2"); got.CallCount != 2 || got.TotalDurationSec != 10 {
		t.Errorf("acc_2: got %+v, want CallCount=2 TotalDurationSec=10", got)
	}
}
