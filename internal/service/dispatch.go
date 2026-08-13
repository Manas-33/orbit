package service

import (
	"context"
	"sync"
	"time"
)

// DispatchHub turns a worker's blind lease poll into an event-driven wait. Producers
// (a job was created, a worker freed capacity) call Signal; a worker with no work to
// do parks in Wait until the next Signal, a timeout, or context cancellation.
//
// The hub only decides *when* a waiting worker re-checks the queue — the database
// claim (SELECT ... FOR UPDATE SKIP LOCKED) remains the sole authority on *who* gets
// a job, so this adds no scheduling races.
type DispatchHub struct {
	mu   sync.Mutex
	subs map[chan struct{}]struct{}
}

func NewDispatchHub() *DispatchHub {
	return &DispatchHub{subs: make(map[chan struct{}]struct{})}
}

// Signal wakes every current waiter. It never blocks: each subscriber channel is
// buffered (size 1) and a non-blocking send coalesces bursts into a single wake-up.
func (h *DispatchHub) Signal() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// subscribe registers a waiter and returns its channel plus an idempotent
// unsubscribe function.
func (h *DispatchHub) subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	h.subs[ch] = struct{}{}
	h.mu.Unlock()

	var once sync.Once
	return ch, func() {
		once.Do(func() {
			h.mu.Lock()
			delete(h.subs, ch)
			h.mu.Unlock()
		})
	}
}

// Wait blocks until the next Signal, until timeout elapses, or until ctx is done.
// It always unsubscribes on return, so waiters cannot leak.
func (h *DispatchHub) Wait(ctx context.Context, timeout time.Duration) {
	ch, cancel := h.subscribe()
	defer cancel()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-ch:
	case <-timer.C:
	}
}

// subscriberCount reports the number of active waiters (used by tests to assert no
// leaks).
func (h *DispatchHub) subscriberCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.subs)
}
