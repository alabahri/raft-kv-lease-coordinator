package lease

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLeaseExclusivityExpiryAndFencingTokens(t *testing.T) {
	now := time.Unix(1700000000, 0)
	m := NewManager().WithClock(func() time.Time { return now })

	l1, err := m.Acquire("db-primary", "worker-A", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if l1.FenceToken != 1 {
		t.Fatalf("expected fence token 1, got %d", l1.FenceToken)
	}

	// Second holder denied while active.
	if _, err := m.Acquire("db-primary", "worker-B", 5*time.Second); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected ErrLeaseHeld, got %v", err)
	}

	// Advance clock past TTL; worker-B acquires lease with higher fencing token (2).
	now = now.Add(6 * time.Second)
	l2, err := m.Acquire("db-primary", "worker-B", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if l2.FenceToken <= l1.FenceToken {
		t.Fatalf("expected monotonic fence token > %d, got %d", l1.FenceToken, l2.FenceToken)
	}

	// worker-B commits state using token 2.
	if err := m.PutFenced("config/epoch", "new-leader", l2.FenceToken); err != nil {
		t.Fatal(err)
	}

	// Zombie worker-A wakes up from GC pause and tries writing with stale token 1 -> MUST BE REJECTED!
	if err := m.PutFenced("config/epoch", "zombie-overwrite", l1.FenceToken); !errors.Is(err, ErrStaleFenceToken) {
		t.Fatalf("expected ErrStaleFenceToken, got %v", err)
	}

	val, tok, ok := m.Get("config/epoch")
	if !ok || val != "new-leader" || tok != l2.FenceToken {
		t.Fatalf("unexpected state after zombie rejection: val=%q tok=%d ok=%v", val, tok, ok)
	}
}

func TestLeaseConcurrentAcquireExclusivity(t *testing.T) {
	m := NewManager()
	var winners atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			if _, err := m.Acquire("singleton-job", "node-"+string(rune('A'+id)), time.Minute); err == nil {
				winners.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if got := winners.Load(); got != 1 {
		t.Fatalf("expected exactly 1 lease winner out of 32 concurrent contenders, got %d", got)
	}
}

func TestWatchFanout(t *testing.T) {
	m := NewManager()
	ch, cancel := m.Subscribe()
	defer cancel()

	_, _ = m.Acquire("res-1", "h1", time.Minute)
	select {
	case ev := <-ch:
		if ev.Type != "lease.acquired" || ev.Key != "res-1" {
			t.Fatalf("unexpected event: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for watch event")
	}
}

func BenchmarkLeaseAcquireRenew(b *testing.B) {
	m := NewManager()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l, _ := m.Acquire("bench-res", "holder", time.Minute)
		_, _ = m.Renew("bench-res", "holder", l.FenceToken, time.Minute)
	}
}

func BenchmarkFencedPut(b *testing.B) {
	m := NewManager()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m.PutFenced("bench-key", "val", uint64(i+1))
	}
}
