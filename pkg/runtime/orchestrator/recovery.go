package orchestrator

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// RecoveryPolicy defines how recovery handles a failed component.
type RecoveryPolicy struct {
	// MaxRetries limits restart attempts per component.
	MaxRetries int
	// BaseBackoff is the initial delay between retries.
	BaseBackoff time.Duration
	// MaxBackoff caps the exponential backoff delay.
	MaxBackoff time.Duration
	// EnableIsolation triggers isolation after max retries.
	EnableIsolation bool
	// EnableDegradedMode switches to degraded mode instead of crash.
	EnableDegradedMode bool
	// PropagateUpstream restarts dependents in dependency order.
	PropagateUpstream bool
}

// DefaultRecoveryPolicy returns sensible defaults.
func DefaultRecoveryPolicy() RecoveryPolicy {
	return RecoveryPolicy{
		MaxRetries:         3,
		BaseBackoff:        500 * time.Millisecond,
		MaxBackoff:         30 * time.Second,
		EnableIsolation:    true,
		EnableDegradedMode: true,
		PropagateUpstream:  false,
	}
}

// RecoveryCoordinator manages component recovery actions.
type RecoveryCoordinator struct {
	registry   *Registry
	eventBus   *EventBus
	cfg        RecoveryPolicy
	mu         sync.Mutex
	retryCount map[ComponentID]int
}

// NewRecoveryCoordinator creates a recovery coordinator.
func NewRecoveryCoordinator(registry *Registry, eventBus *EventBus, cfg RecoveryPolicy) *RecoveryCoordinator {
	return &RecoveryCoordinator{
		registry:   registry,
		eventBus:   eventBus,
		cfg:        cfg,
		retryCount: make(map[ComponentID]int),
	}
}

// Recover attempts to recover a failed component.
// Each call counts as one recovery attempt. After MaxRetries consecutive
// failures, the component is isolated (and degraded if enabled).
func (rc *RecoveryCoordinator) Recover(ctx context.Context, id ComponentID, err error) error {
	rc.mu.Lock()
	rc.retryCount[id]++
	count := rc.retryCount[id]
	rc.mu.Unlock()

	rc.eventBus.Emit(Event{
		Type:      EventRecoveryStarted,
		Component: id,
		Error:     err,
		Timestamp: time.Now(),
	})

	defer func() {
		rc.eventBus.Emit(Event{
			Type:      EventRecoveryCompleted,
			Component: id,
			Timestamp: time.Now(),
		})
	}()

	if count > rc.cfg.MaxRetries {
		// Max retries exceeded — isolate.
		if rc.cfg.EnableIsolation {
			rc.registry.SetIsolated(id, true)
			rc.registry.SetError(id, fmt.Sprintf("isolated after %d failed recovery attempts: %v", count, err))
			rc.eventBus.Emit(Event{
				Type:      EventIsolationApplied,
				Component: id,
				Payload:   fmt.Sprintf("max retries (%d) exceeded", rc.cfg.MaxRetries),
				Timestamp: time.Now(),
			})
		}
		if rc.cfg.EnableDegradedMode {
			rc.registry.UpdateState(id, StateDegraded)
		}
		return fmt.Errorf("orchestrator: component %q recovery failed after %d retries: %w", id, count, err)
	}

	// Exponential backoff.
	backoff := rc.cfg.BaseBackoff * (1 << uint(count-1))
	if backoff > rc.cfg.MaxBackoff {
		backoff = rc.cfg.MaxBackoff
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(backoff):
	}

	// Restart the component.
	c, ok := rc.registry.Get(id)
	if !ok {
		return fmt.Errorf("orchestrator: component %q not found for recovery", id)
	}

	rc.registry.UpdateState(id, StateStarting)
	startCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if startErr := c.Start(startCtx); startErr != nil {
		rc.registry.RecordFailure(id)
		rc.registry.SetError(id, startErr.Error())
		rc.eventBus.Emit(Event{
			Type:      EventComponentFailed,
			Component: id,
			Error:     startErr,
			Timestamp: time.Now(),
		})
		return fmt.Errorf("orchestrator: component %q restart failed: %w", id, startErr)
	}

	rc.registry.RecordRestart(id)
	rc.registry.UpdateState(id, StateRunning)
	rc.registry.UpdateHealth(id, core.HealthOK)
	rc.registry.SetError(id, "")

	rc.eventBus.Emit(Event{
		Type:      EventComponentRecovered,
		Component: id,
		Timestamp: time.Now(),
	})

	return nil
}

// ResetRetryCount clears the retry counter for a component (e.g., after manual recovery).
func (rc *RecoveryCoordinator) ResetRetryCount(id ComponentID) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	delete(rc.retryCount, id)
}

// SetPolicy updates the recovery policy at runtime.
func (rc *RecoveryCoordinator) SetPolicy(cfg RecoveryPolicy) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.cfg = cfg
}
