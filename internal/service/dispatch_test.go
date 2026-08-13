package service

import (
	"context"
	"testing"
	"time"
)

func TestDispatchHubSignalWakesWaiter(t *testing.T) {
	h := NewDispatchHub()
	woke := make(chan struct{})
	go func() {
		h.Wait(context.Background(), 5*time.Second)
		close(woke)
	}()

	// Let the goroutine subscribe, then signal.
	time.Sleep(50 * time.Millisecond)
	h.Signal()

	select {
	case <-woke:
	case <-time.After(time.Second):
		t.Fatal("Signal did not wake the waiter")
	}
}

func TestDispatchHubWaitTimesOut(t *testing.T) {
	h := NewDispatchHub()
	start := time.Now()
	h.Wait(context.Background(), 60*time.Millisecond)
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("Wait returned too early (%v); expected to block for the timeout", elapsed)
	}
}

func TestDispatchHubWaitRespectsContext(t *testing.T) {
	h := NewDispatchHub()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	h.Wait(ctx, 5*time.Second)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Wait ignored cancelled context (blocked %v)", elapsed)
	}
}

func TestDispatchHubNoWaiterLeak(t *testing.T) {
	h := NewDispatchHub()
	h.Wait(context.Background(), 10*time.Millisecond) // subscribe -> timeout -> unsubscribe
	if n := h.subscriberCount(); n != 0 {
		t.Fatalf("expected 0 subscribers after Wait returns, got %d", n)
	}
}
