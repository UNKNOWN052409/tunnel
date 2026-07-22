package resilience

import (
	"sync"
	"testing"
	"time"
)

func TestCircuitBreakerClosedToOpen(t *testing.T) {
	r := NewCircuitBreakerRegistry(CircuitConfig{
		FailureThreshold: 3,
		SuccessThreshold: 1,
		Timeout:          50 * time.Millisecond,
		MaxHalfOpen:      1,
	})

	errCount := 0
	for i := 0; i < 3; i++ {
		err := r.Execute("test", func() error {
			return ErrCircuitOpen // simulate failure
		})
		if err != ErrCircuitOpen {
			errCount++
		}
	}

	// The 4th call should return ErrCircuitOpen immediately
	err := r.Execute("test", func() error {
		return nil
	})
	if err != ErrCircuitOpen {
		t.Errorf("expected ErrCircuitOpen after threshold, got %v", err)
	}

	_ = errCount
}

func TestCircuitBreakerOpenToHalfOpenToClosed(t *testing.T) {
	r := NewCircuitBreakerRegistry(CircuitConfig{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		Timeout:          50 * time.Millisecond,
		MaxHalfOpen:      1,
	})

	// Trip the circuit
	for i := 0; i < 2; i++ {
		_ = r.Execute("test", func() error { return ErrCircuitOpen })
	}

	// Should be open
	state, _ := r.State("test")
	if state != CircuitOpen {
		t.Fatalf("expected circuit open, got %v", state)
	}

	// Wait for timeout
	time.Sleep(100 * time.Millisecond)

	// Should be half-open now — call succeeds
	err := r.Execute("test", func() error { return nil })
	if err != nil {
		t.Errorf("expected success in half-open, got %v", err)
	}

	// Should be closed now
	state, _ = r.State("test")
	if state != CircuitClosed {
		t.Errorf("expected circuit closed after successful probe, got %v", state)
	}
}

func TestCircuitBreakerHalfOpenFailure(t *testing.T) {
	r := NewCircuitBreakerRegistry(CircuitConfig{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		Timeout:          50 * time.Millisecond,
		MaxHalfOpen:      1,
	})

	// Trip the circuit
	for i := 0; i < 2; i++ {
		_ = r.Execute("test", func() error { return ErrCircuitOpen })
	}

	// Wait for half-open
	time.Sleep(100 * time.Millisecond)

	// Probe fails
	err := r.Execute("test", func() error { return ErrCircuitOpen })
	if err != ErrCircuitOpen {
		t.Errorf("expected failure in half-open to reopen, got %v", err)
	}

	// Should be open again
	state, _ := r.State("test")
	if state != CircuitOpen {
		t.Errorf("expected circuit open after failed probe, got %v", state)
	}
}

func TestCircuitBreakerRegistryGetOrCreate(t *testing.T) {
	r := NewCircuitBreakerRegistry(DefaultCircuitConfig())

	cb1 := r.Get("ep1")
	cb2 := r.Get("ep1")
	if cb1 != cb2 {
		t.Error("expected same circuit breaker for same endpoint")
	}

	cb3 := r.Get("ep2")
	if cb1 == cb3 {
		t.Error("expected different circuit breaker for different endpoint")
	}
}

func TestCircuitBreakerRegistrySetAndDelete(t *testing.T) {
	r := NewCircuitBreakerRegistry(DefaultCircuitConfig())

	r.Set("custom", CircuitConfig{FailureThreshold: 10})
	state, ok := r.State("custom")
	if !ok {
		t.Fatal("expected custom endpoint to exist")
	}
	if state != CircuitClosed {
		t.Errorf("expected closed, got %v", state)
	}

	r.Delete("custom")
	_, ok = r.State("custom")
	if ok {
		t.Error("expected custom endpoint to be deleted")
	}
}

func TestCircuitBreakerConcurrent(t *testing.T) {
	r := NewCircuitBreakerRegistry(CircuitConfig{
		FailureThreshold: 3,
		SuccessThreshold: 1,
		Timeout:          10 * time.Millisecond,
		MaxHalfOpen:      1,
	})

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_ = r.Execute("concurrent", func() error {
				if idx%2 == 0 {
					return ErrCircuitOpen
				}
				return nil
			})
		}(i)
	}
	wg.Wait()
}

func TestCircuitBreakerOnStateChange(t *testing.T) {
	changes := make(chan CircuitStateChange, 10)
	r := NewCircuitBreakerRegistry(CircuitConfig{
		FailureThreshold: 2,
		SuccessThreshold: 1,
		Timeout:          50 * time.Millisecond,
		MaxHalfOpen:      1,
	})

	r.OnStateChange(func(change CircuitStateChange) {
		changes <- change
	})

	// Trip
	for i := 0; i < 2; i++ {
		_ = r.Execute("change-test", func() error { return ErrCircuitOpen })
	}

	select {
	case c := <-changes:
		if c.To != CircuitOpen {
			t.Errorf("expected transition to Open, got %v", c.To)
		}
		if c.Endpoint != "change-test" {
			t.Errorf("expected change-test, got %s", c.Endpoint)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("expected state change notification")
	}
}

func TestCircuitBreakerStates(t *testing.T) {
	r := NewCircuitBreakerRegistry(DefaultCircuitConfig())

	_ = r.Get("a")
	_ = r.Get("b")

	states := r.States()
	if len(states) != 2 {
		t.Errorf("expected 2 states, got %d", len(states))
	}
	for _, s := range states {
		if s != CircuitClosed {
			t.Errorf("expected all closed, got %v", s)
		}
	}
}
