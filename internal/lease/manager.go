package lease

import (
	"errors"
	"sync"
	"time"
)

var (
	// ErrLeaseHeld indicates another holder owns a non-expired lease on the resource.
	ErrLeaseHeld = errors.New("lease: resource currently leased by another holder")
	// ErrInvalidToken indicates the supplied fencing token or holder does not match the active lease.
	ErrInvalidToken = errors.New("lease: invalid holder or fencing token")
	// ErrStaleFenceToken indicates a zombie client attempted to write with a superseded fencing token.
	ErrStaleFenceToken = errors.New("kv: stale fencing token rejected")
)

// Lease represents an exclusive time-bounded lock paired with a strictly monotonic fencing token.
type Lease struct {
	Resource   string    `json:"resource"`
	Holder     string    `json:"holder"`
	FenceToken uint64    `json:"fence_token"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// Event is emitted to SSE watch subscribers whenever a lease or KV entry changes.
type Event struct {
	Type       string    `json:"type"`
	Key        string    `json:"key"`
	Value      string    `json:"value,omitempty"`
	Holder     string    `json:"holder,omitempty"`
	FenceToken uint64    `json:"fence_token"`
	Timestamp  time.Time `json:"timestamp"`
}

// Manager coordinates distributed leases, monotonic fencing tokens, fenced KV storage, and watch fan-out.
type Manager struct {
	mu             sync.Mutex
	nowFn          func() time.Time
	nextFenceToken uint64
	leases         map[string]Lease
	kv             map[string]string
	highWatermark  map[string]uint64
	watchers       map[chan Event]struct{}
}

// NewManager creates a new Lease & Fenced KV Manager.
func NewManager() *Manager {
	return &Manager{
		nowFn:         time.Now,
		leases:        make(map[string]Lease),
		kv:            make(map[string]string),
		highWatermark: make(map[string]uint64),
		watchers:      make(map[chan Event]struct{}),
	}
}

// WithClock overrides the clock for deterministic expiration tests.
func (m *Manager) WithClock(nowFn func() time.Time) *Manager {
	m.nowFn = nowFn
	return m
}

// Acquire grants an exclusive lease on resource and issues a strictly higher fencing token.
func (m *Manager) Acquire(resource, holder string, ttl time.Duration) (Lease, error) {
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	now := m.nowFn()
	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.leases[resource]; ok && existing.ExpiresAt.After(now) && existing.Holder != holder {
		return Lease{}, ErrLeaseHeld
	}
	m.nextFenceToken++
	l := Lease{
		Resource:   resource,
		Holder:     holder,
		FenceToken: m.nextFenceToken,
		ExpiresAt:  now.Add(ttl),
	}
	m.leases[resource] = l
	m.emitLocked(Event{
		Type:       "lease.acquired",
		Key:        resource,
		Holder:     holder,
		FenceToken: l.FenceToken,
		Timestamp:  now,
	})
	return l, nil
}

// Renew extends an active lease without changing its fencing token.
func (m *Manager) Renew(resource, holder string, token uint64, ttl time.Duration) (Lease, error) {
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	now := m.nowFn()
	m.mu.Lock()
	defer m.mu.Unlock()

	existing, ok := m.leases[resource]
	if !ok || !existing.ExpiresAt.After(now) || existing.Holder != holder || existing.FenceToken != token {
		return Lease{}, ErrInvalidToken
	}
	existing.ExpiresAt = now.Add(ttl)
	m.leases[resource] = existing
	return existing, nil
}

// Release relinquishes an active lease held by holder with token.
func (m *Manager) Release(resource, holder string, token uint64) error {
	now := m.nowFn()
	m.mu.Lock()
	defer m.mu.Unlock()

	existing, ok := m.leases[resource]
	if !ok || existing.Holder != holder || existing.FenceToken != token {
		return ErrInvalidToken
	}
	delete(m.leases, resource)
	m.emitLocked(Event{
		Type:       "lease.released",
		Key:        resource,
		Holder:     holder,
		FenceToken: token,
		Timestamp:  now,
	})
	return nil
}

// ExpireStale purges expired leases and emits expiry events.
func (m *Manager) ExpireStale() int {
	now := m.nowFn()
	m.mu.Lock()
	defer m.mu.Unlock()

	expired := 0
	for res, l := range m.leases {
		if !l.ExpiresAt.After(now) {
			delete(m.leases, res)
			m.emitLocked(Event{
				Type:       "lease.expired",
				Key:        res,
				Holder:     l.Holder,
				FenceToken: l.FenceToken,
				Timestamp:  now,
			})
			expired++
		}
	}
	return expired
}

// PutFenced writes key=value only if fenceToken >= the key's high-watermark token.
// This enforces Kleppmann's fencing-token safety invariant, preventing zombie leaders
// from overwriting newer committed state after a GC pause or network partition.
func (m *Manager) PutFenced(key, value string, fenceToken uint64) error {
	now := m.nowFn()
	m.mu.Lock()
	defer m.mu.Unlock()

	if hw := m.highWatermark[key]; fenceToken < hw || fenceToken == 0 {
		return ErrStaleFenceToken
	}
	m.highWatermark[key] = fenceToken
	m.kv[key] = value
	m.emitLocked(Event{
		Type:       "kv.put",
		Key:        key,
		Value:      value,
		FenceToken: fenceToken,
		Timestamp:  now,
	})
	return nil
}

// Get returns the current value and highest applied fencing token for key.
func (m *Manager) Get(key string) (value string, fenceToken uint64, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, exists := m.kv[key]
	return v, m.highWatermark[key], exists
}

// Subscribe registers a non-blocking buffered watch channel.
func (m *Manager) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, 32)
	m.mu.Lock()
	m.watchers[ch] = struct{}{}
	m.mu.Unlock()
	cancel := func() {
		m.mu.Lock()
		if _, ok := m.watchers[ch]; ok {
			delete(m.watchers, ch)
			close(ch)
		}
		m.mu.Unlock()
	}
	return ch, cancel
}

func (m *Manager) emitLocked(ev Event) {
	for ch := range m.watchers {
		select {
		case ch <- ev:
		default:
			// Drop slow subscriber event rather than blocking consensus/lease operations.
		}
	}
}
