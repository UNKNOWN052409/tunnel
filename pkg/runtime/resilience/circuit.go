package resilience

import (
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// circuitBreaker — per-endpoint 3-state circuit breaker
// ──────────────────────────────────────────────

// CircuitConfig configures a single circuit breaker.
type CircuitConfig struct {
	FailureThreshold int           // failures before opening circuit (default 5)
	SuccessThreshold int           // successes in half-open before closing (default 2)
	Timeout          time.Duration // time before moving from open to half-open (default 30s)
	MaxHalfOpen      int           // max concurrent calls in half-open state (default 1)
}

// DefaultCircuitConfig returns sensible defaults.
func DefaultCircuitConfig() CircuitConfig {
	return CircuitConfig{
		FailureThreshold: 5,
		SuccessThreshold: 2,
		Timeout:          30 * time.Second,
		MaxHalfOpen:      1,
	}
}

// circuitState tracks the mutable state of a single circuit.
type circuitState struct {
	state                CircuitState
	consecutiveFailures  int
	consecutiveSuccesses int
	lastFailureTime      time.Time
	halfOpenCount        int32 // atomic semaphore for half-open calls
}

// circuitBreaker wraps a single endpoint's circuit logic.
type circuitBreaker struct {
	config   CircuitConfig
	mu       sync.RWMutex
	state    circuitState
	onChange func(CircuitStateChange)
}

func newCircuitBreaker(config CircuitConfig) *circuitBreaker {
	return &circuitBreaker{
		config: config,
		state: circuitState{
			state: CircuitClosed,
		},
	}
}

func (cb *circuitBreaker) Execute(fn func() error) error {
	// Fast path: check state without locking
	state := cb.currentState()
	if state == CircuitOpen {
		return ErrCircuitOpen
	}

	// For half-open, limit concurrent calls
	if state == CircuitHalfOpen {
		if !atomic.CompareAndSwapInt32(&cb.state.halfOpenCount, 0, 1) {
			return ErrCircuitOpen // another probe is already in-flight
		}
		defer atomic.StoreInt32(&cb.state.halfOpenCount, 0)
	}

	err := fn()
	cb.recordResult(err == nil)
	return err
}

func (cb *circuitBreaker) currentState() CircuitState {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	s := cb.state.state
	if s == CircuitOpen {
		// Check if timeout has elapsed to auto-transition to half-open
		if time.Since(cb.state.lastFailureTime) >= cb.config.Timeout {
			// Need write lock for transition
			cb.mu.RUnlock()
			cb.mu.Lock()
			if cb.state.state == CircuitOpen {
				cb.transitionTo(CircuitHalfOpen, "timeout elapsed")
			}
			cb.mu.Unlock()
			cb.mu.RLock()
			return cb.state.state
		}
	}
	return s
}

func (cb *circuitBreaker) recordResult(success bool) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if success {
		cb.state.consecutiveFailures = 0
		cb.state.consecutiveSuccesses++
		switch cb.state.state {
		case CircuitHalfOpen:
			if cb.state.consecutiveSuccesses >= cb.config.SuccessThreshold {
				cb.transitionTo(CircuitClosed, "success threshold reached in half-open")
			}
		case CircuitClosed:
			// Reset on success (sliding window behavior)
			if cb.state.consecutiveSuccesses > 1000 {
				cb.state.consecutiveSuccesses = 0 // prevent overflow
			}
		}
	} else {
		cb.state.consecutiveSuccesses = 0
		cb.state.consecutiveFailures++
		switch cb.state.state {
		case CircuitClosed:
			if cb.state.consecutiveFailures >= cb.config.FailureThreshold {
				cb.state.lastFailureTime = time.Now()
				cb.transitionTo(CircuitOpen, "failure threshold reached")
			}
		case CircuitHalfOpen:
			cb.state.lastFailureTime = time.Now()
			cb.transitionTo(CircuitOpen, "probe failed in half-open")
		}
	}
}

func (cb *circuitBreaker) transitionTo(to CircuitState, reason string) {
	from := cb.state.state
	cb.state.state = to
	if to == CircuitOpen || to == CircuitClosed {
		cb.state.consecutiveFailures = 0
		cb.state.consecutiveSuccesses = 0
	}
	cb.state.halfOpenCount = 0

	if cb.onChange != nil {
		cb.onChange(CircuitStateChange{
			Endpoint:  "",
			From:      from,
			To:        to,
			Reason:    reason,
			Timestamp: time.Now(),
		})
	}
}

// ──────────────────────────────────────────────
// CircuitBreakerRegistry
// ──────────────────────────────────────────────

// CircuitBreakerRegistry manages per-endpoint circuit breakers.
type CircuitBreakerRegistry struct {
	mu       sync.RWMutex
	circuits map[string]*circuitBreaker
	config   CircuitConfig
	onChange func(CircuitStateChange)
}

// NewCircuitBreakerRegistry creates a circuit breaker registry.
func NewCircuitBreakerRegistry(config CircuitConfig) *CircuitBreakerRegistry {
	if config.FailureThreshold <= 0 {
		config.FailureThreshold = 5
	}
	if config.SuccessThreshold <= 0 {
		config.SuccessThreshold = 2
	}
	if config.Timeout <= 0 {
		config.Timeout = 30 * time.Second
	}
	if config.MaxHalfOpen <= 0 {
		config.MaxHalfOpen = 1
	}
	return &CircuitBreakerRegistry{
		circuits: make(map[string]*circuitBreaker),
		config:   config,
	}
}

// Get returns or creates a circuit breaker for the given endpoint.
func (r *CircuitBreakerRegistry) Get(endpoint string) *circuitBreaker {
	r.mu.RLock()
	cb, ok := r.circuits[endpoint]
	r.mu.RUnlock()
	if ok {
		return cb
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	// Double-check after acquiring write lock
	if cb, ok := r.circuits[endpoint]; ok {
		return cb
	}
	cb = newCircuitBreaker(r.config)
	cb.onChange = func(change CircuitStateChange) {
		change.Endpoint = endpoint
		if r.onChange != nil {
			r.onChange(change)
		}
	}
	r.circuits[endpoint] = cb
	return cb
}

// Set overwrites the circuit breaker for an endpoint with a custom config.
func (r *CircuitBreakerRegistry) Set(endpoint string, config CircuitConfig) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cb := newCircuitBreaker(config)
	cb.onChange = func(change CircuitStateChange) {
		change.Endpoint = endpoint
		if r.onChange != nil {
			r.onChange(change)
		}
	}
	r.circuits[endpoint] = cb
}

// Delete removes a circuit breaker.
func (r *CircuitBreakerRegistry) Delete(endpoint string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.circuits, endpoint)
}

// State returns the circuit state for an endpoint.
func (r *CircuitBreakerRegistry) State(endpoint string) (CircuitState, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	cb, ok := r.circuits[endpoint]
	if !ok {
		return CircuitClosed, false
	}
	return cb.currentState(), true
}

// States returns all circuit states.
func (r *CircuitBreakerRegistry) States() map[string]CircuitState {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make(map[string]CircuitState, len(r.circuits))
	for ep, cb := range r.circuits {
		result[ep] = cb.currentState()
	}
	return result
}

// Execute wraps a function with circuit breaker protection for the given endpoint.
func (r *CircuitBreakerRegistry) Execute(endpoint string, fn func() error) error {
	cb := r.Get(endpoint)
	return cb.Execute(fn)
}

// OnStateChange registers a global callback for state transitions.
func (r *CircuitBreakerRegistry) OnStateChange(fn func(CircuitStateChange)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onChange = fn
}
