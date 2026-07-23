package tunnel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Lifecycle manages a tunnel's state machine.
// Each state transition is validated and logged. Timeouts are enforced per state.
type Lifecycle struct {
	mu sync.RWMutex

	state        TunnelState
	stateEntered time.Time

	// State-specific timeouts
	timeouts map[TunnelState]time.Duration

	// Error state
	lastError error

	// State transition callbacks
	onTransition func(from, to TunnelState)

	// Cancellation
	ctx    context.Context
	cancel context.CancelFunc

	// State reached signals for blocking waiters
	stateChans map[TunnelState][]chan struct{}

	closed int32
}

// LifecycleOption configures the lifecycle manager.
type LifecycleOption func(*Lifecycle)

// WithStateTimeout sets the timeout for a specific state.
func WithStateTimeout(state TunnelState, timeout time.Duration) LifecycleOption {
	return func(lc *Lifecycle) { lc.timeouts[state] = timeout }
}

// WithTransitionCallback sets a callback for state transitions.
func WithTransitionCallback(fn func(from, to TunnelState)) LifecycleOption {
	return func(lc *Lifecycle) { lc.onTransition = fn }
}

// NewLifecycle creates a new lifecycle manager.
func NewLifecycle(opts ...LifecycleOption) *Lifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	lc := &Lifecycle{
		state:        TunnelStateNew,
		stateEntered: time.Now(),
		timeouts:     defaultTimeouts(),
		ctx:          ctx,
		cancel:       cancel,
		stateChans:   make(map[TunnelState][]chan struct{}),
	}
	for _, o := range opts {
		o(lc)
	}
	return lc
}

// defaultTimeouts returns the default timeout configuration.
func defaultTimeouts() map[TunnelState]time.Duration {
	return map[TunnelState]time.Duration{
		TunnelStateInitializing:   10 * time.Second,
		TunnelStateAuthenticating: 30 * time.Second,
		TunnelStateNegotiating:    15 * time.Second,
		TunnelStatePaused:         60 * time.Second,
		TunnelStateRecovering:     120 * time.Second, // cumulative with backoff
		TunnelStateMigrating:      30 * time.Second,
		TunnelStateClosing:        30 * time.Second,
	}
}

// State returns the current tunnel state.
func (lc *Lifecycle) State() TunnelState {
	lc.mu.RLock()
	defer lc.mu.RUnlock()
	return lc.state
}

// StateDuration returns how long the tunnel has been in the current state.
func (lc *Lifecycle) StateDuration() time.Duration {
	lc.mu.RLock()
	defer lc.mu.RUnlock()
	return time.Since(lc.stateEntered)
}

// Transition transitions the tunnel to a new state.
// Returns an error if the transition is invalid.
func (lc *Lifecycle) Transition(to TunnelState) error {
	return lc.TransitionWithError(to, nil)
}

// TransitionWithError transitions to a new state with an optional error.
func (lc *Lifecycle) TransitionWithError(to TunnelState, err error) error {
	if atomic.LoadInt32(&lc.closed) != 0 {
		return ErrTunnelClosed
	}

	lc.mu.Lock()
	defer lc.mu.Unlock()

	from := lc.state

	if !isValidTransition(from, to) {
		return fmt.Errorf("%w: cannot transition from %s to %s", ErrInvalidState, from, to)
	}

	lc.state = to
	lc.stateEntered = time.Now()
	if err != nil {
		lc.lastError = err
	}

	// Notify callback
	if lc.onTransition != nil {
		lc.onTransition(from, to)
	}

	// Notify waiters
	if chans, ok := lc.stateChans[to]; ok {
		for _, ch := range chans {
			close(ch)
		}
		delete(lc.stateChans, to)
	}

	return nil
}

// WaitForState blocks until the tunnel reaches the given state or the context is cancelled.
func (lc *Lifecycle) WaitForState(ctx context.Context, target TunnelState) error {
	lc.mu.Lock()
	if lc.state == target {
		lc.mu.Unlock()
		return nil
	}

	ch := make(chan struct{})
	lc.stateChans[target] = append(lc.stateChans[target], ch)
	lc.mu.Unlock()

	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// LastError returns the last error recorded during a failed transition.
func (lc *Lifecycle) LastError() error {
	lc.mu.RLock()
	defer lc.mu.RUnlock()
	return lc.lastError
}

// Close terminates the lifecycle.
func (lc *Lifecycle) Close() {
	atomic.StoreInt32(&lc.closed, 1)
	lc.cancel()

	lc.mu.Lock()
	defer lc.mu.Unlock()
	for _, chans := range lc.stateChans {
		for _, ch := range chans {
			close(ch)
		}
	}
	lc.stateChans = make(map[TunnelState][]chan struct{})
}

// Context returns the lifecycle context, cancelled on Close.
func (lc *Lifecycle) Context() context.Context {
	return lc.ctx
}

// RunWithTimeout runs fn with the configured timeout for the current state.
func (lc *Lifecycle) RunWithTimeout(fn func(ctx context.Context) error) error {
	lc.mu.RLock()
	state := lc.state
	timeout, hasTimeout := lc.timeouts[state]
	lc.mu.RUnlock()

	if !hasTimeout {
		return fn(lc.ctx)
	}

	ctx, cancel := context.WithTimeout(lc.ctx, timeout)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- fn(ctx)
	}()

	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("%w: state %s timed out after %v", ErrInvalidState, state, timeout)
	}
}

// isValidTransition checks if a state transition is allowed.
func isValidTransition(from, to TunnelState) bool {
	switch from {
	case TunnelStateNew:
		return to == TunnelStateInitializing

	case TunnelStateInitializing:
		return to == TunnelStateAuthenticating || to == TunnelStateClosing

	case TunnelStateAuthenticating:
		return to == TunnelStateNegotiating || to == TunnelStateClosing

	case TunnelStateNegotiating:
		return to == TunnelStateActive || to == TunnelStateClosing

	case TunnelStateActive:
		return to == TunnelStatePaused || to == TunnelStateMigrating || to == TunnelStateClosing

	case TunnelStatePaused:
		return to == TunnelStateRecovering || to == TunnelStateClosing

	case TunnelStateRecovering:
		return to == TunnelStateActive || to == TunnelStateClosing

	case TunnelStateMigrating:
		return to == TunnelStateActive || to == TunnelStateRecovering || to == TunnelStateClosing

	case TunnelStateClosing:
		return to == TunnelStateClosed

	case TunnelStateClosed:
		return to == TunnelStateCleanedUp

	case TunnelStateCleanedUp:
		return false // terminal

	default:
		return false
	}
}

// Must be valid: an error to signal impossible transitions.
var errImpossibleTransition = errors.New("tunnel: impossible state transition")
