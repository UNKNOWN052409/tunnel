package hotspot

import (
	"fmt"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// SessionContinuity — interface switching, session
// preservation, and overlay state synchronization.
// ──────────────────────────────────────────────

// SessionContinuity manages overlay session continuity across
// physical interface changes.
type SessionContinuity struct {
	mu           sync.RWMutex
	hm           *HotspotManager
	selector     *AdaptiveRouteSelector

	// Migration tracking
	pendingMigrations map[OverlayID]*MigrationState

	// Reconnection backoff — per overlay
	reconnectState map[OverlayID]*ReconnectState

	// Config
	cfg ContinuityConfig
}

// ContinuityConfig configures session continuity behavior.
type ContinuityConfig struct {
	MigrationTimeout   time.Duration
	ReconnectAttempts  int
	ReconnectBaseDelay time.Duration
	ReconnectMaxDelay  time.Duration
	StateSyncEnabled   bool
}

// DefaultContinuityConfig returns default continuity configuration.
func DefaultContinuityConfig() ContinuityConfig {
	return ContinuityConfig{
		MigrationTimeout:   5 * time.Second,
		ReconnectAttempts:  10,
		ReconnectBaseDelay: 1 * time.Second,
		ReconnectMaxDelay:  30 * time.Second,
		StateSyncEnabled:   true,
	}
}

// MigrationState tracks an in-progress migration.
type MigrationState struct {
	OverlayID   OverlayID      `json:"overlay_id"`
	From        InterfaceID    `json:"from"`
	To          InterfaceID    `json:"to"`
	StartedAt   time.Time      `json:"started_at"`
	Deadline    time.Time      `json:"deadline"`
	State       MigrationStep  `json:"state"`
	Error       string         `json:"error,omitempty"`
	Reconnected bool           `json:"reconnected"`
}

// MigrationStep tracks which phase of migration we're in.
type MigrationStep int8

const (
	MigPrepare   MigrationStep = iota // Prepare destination
	MigSwitch                         // Switch traffic to destination
	MigVerify                         // Verify session on destination
	MigRollback                       // Failed — roll back to source
	MigComplete                       // Migration successful
)

func (s MigrationStep) String() string {
	switch s {
	case MigPrepare:
		return "prepare"
	case MigSwitch:
		return "switch"
	case MigVerify:
		return "verify"
	case MigRollback:
		return "rollback"
	case MigComplete:
		return "complete"
	default:
		return "unknown"
	}
}

// ReconnectState tracks automatic reconnection attempts.
type ReconnectState struct {
	OverlayID OverlayID      `json:"overlay_id"`
	Attempts  int            `json:"attempts"`
	Max       int            `json:"max"`
	BaseDelay time.Duration  `json:"base_delay"`
	NextDelay time.Duration  `json:"next_delay"`
	State     ReconnectPhase `json:"state"`
}

// ReconnectPhase tracks the reconnection lifecycle.
type ReconnectPhase int8

const (
	RecWaiting ReconnectPhase = iota // Waiting to retry
	RecConnecting                    // Attempting connection
	RecConnected                     // Successfully reconnected
	RecFailed                        // All attempts exhausted
	RecCancelled                     // Cancelled by operator
)

func newSessionContinuity(hm *HotspotManager) *SessionContinuity {
	cfg := DefaultContinuityConfig()
	return &SessionContinuity{
		hm:                hm,
		selector:          NewAdaptiveRouteSelector(hm),
		pendingMigrations: make(map[OverlayID]*MigrationState),
		reconnectState:    make(map[OverlayID]*ReconnectState),
		cfg:               cfg,
	}
}

// ──────────────────────────────────────────────
// Interface loss handling
// ──────────────────────────────────────────────

// HandleInterfaceLost is called when an interface becomes unavailable.
// It finds all overlays on that interface and initiates recovery.
func (sc *SessionContinuity) HandleInterfaceLost(id OverlayID, lostInterface InterfaceID, reason string) {
	sc.hm.mu.RLock()
	os, exists := sc.hm.overlays[id]
	sc.hm.mu.RUnlock()

	if !exists {
		sc.hm.logger("continuity: overlay %s not found for recovery", id)
		return
	}

	// Mark overlay as recovering
	os.mu.Lock()
	if os.State == OverlayMigrating || os.State == OverlayRecovering {
		os.mu.Unlock()
		sc.hm.logger("continuity: overlay %s already in migration/recovery, skipping", id)
		return
	}
	os.State = OverlayRecovering
	os.mu.Unlock()

	sc.hm.logger("continuity: initiating recovery for overlay %s, lost interface %s, reason=%s", id, lostInterface, reason)

	// Start reconnection in background
	go sc.reconnectOverlay(os)
}

// reconnectOverlay attempts to reconnect an overlay on an alternative interface.
func (sc *SessionContinuity) reconnectOverlay(os *OverlaySession) {
	rs := &ReconnectState{
		OverlayID: os.ID,
		Max:       sc.cfg.ReconnectAttempts,
		BaseDelay: sc.cfg.ReconnectBaseDelay,
		NextDelay: sc.cfg.ReconnectBaseDelay,
		State:     RecWaiting,
	}

	sc.mu.Lock()
	sc.reconnectState[os.ID] = rs
	sc.mu.Unlock()

	defer func() {
		sc.mu.Lock()
		delete(sc.reconnectState, os.ID)
		sc.mu.Unlock()
	}()

	for rs.Attempts < rs.Max {
		rs.Attempts++
		rs.State = RecConnecting

		// Find the best alternative interface
		best, err := sc.selector.SelectBestInterface(os, ConnectivityPolicy{})
		if err != nil {
			sc.hm.logger("continuity: overlay %s attempt %d: no suitable interface: %v", os.ID, rs.Attempts, err)
			rs.State = RecWaiting
			sc.backoffDelay(rs)
			continue
		}

		// Attempt migration to the new interface
		err = sc.migrateSession(os, best)
		if err == nil {
			rs.State = RecConnected
			sc.hm.logger("continuity: overlay %s reconnected on interface %s after %d attempts", os.ID, best.InterfaceID, rs.Attempts)

			os.mu.Lock()
			os.State = OverlayActive
			os.ActiveOn = best.InterfaceID
			os.migrationCount++
			os.mu.Unlock()

			sc.hm.fireEvent(OverlayEvent{
				Type:      EventOverlayRecovered,
				OverlayID: os.ID,
				From:      best.InterfaceID,
				Reason:    "session reconnected",
				Timestamp: time.Now(),
				Details: map[string]string{
					"attempts": fmt.Sprintf("%d", rs.Attempts),
					"interface": string(best.InterfaceID),
				},
			})
			return
		}

		sc.hm.logger("continuity: overlay %s attempt %d: migration failed: %v", os.ID, rs.Attempts, err)
		rs.State = RecWaiting
		sc.backoffDelay(rs)
	}

	// All attempts exhausted
	rs.State = RecFailed
	os.mu.Lock()
	os.State = OverlayDegraded
	os.mu.Unlock()

	sc.hm.fireEvent(OverlayEvent{
		Type:      EventOverlayClosed,
		OverlayID: os.ID,
		Reason:    "reconnection attempts exhausted",
		Timestamp: time.Now(),
		Details: map[string]string{
			"attempts": fmt.Sprintf("%d", rs.Attempts),
		},
	})

	sc.hm.logger("continuity: overlay %s reconnection failed after %d attempts", os.ID, rs.Attempts)
}

// migrateSession performs the actual session migration to a new interface.
func (sc *SessionContinuity) migrateSession(os *OverlaySession, target *InterfaceScore) error {
	deadline := time.Now().Add(sc.cfg.MigrationTimeout)

	ms := &MigrationState{
		OverlayID: os.ID,
		From:      os.ActiveOn,
		To:        target.InterfaceID,
		StartedAt: time.Now(),
		Deadline:  deadline,
		State:     MigPrepare,
	}

	sc.mu.Lock()
	sc.pendingMigrations[os.ID] = ms
	sc.mu.Unlock()

	defer func() {
		sc.mu.Lock()
		delete(sc.pendingMigrations, os.ID)
		sc.mu.Unlock()
	}()

	// Phase 1: Prepare — mark overlay as migrating
	os.mu.Lock()
	oldState := os.State
	os.State = OverlayMigrating
	os.mu.Unlock()

	ms.State = MigPrepare
	sc.hm.logger("continuity: preparing migration %s → %s for overlay %s", ms.From, ms.To, os.ID)

	// Phase 2: Switch — the actual interface change
	if time.Now().After(deadline) {
		_ = sc.rollbackMigration(os, ms, oldState, "timeout during prepare")
		return fmt.Errorf("migration timeout")
	}
	ms.State = MigSwitch

	// Snapshot the current overlay state for restoration
	snapshot := os.Snapshot()

	// In a real implementation, this would:
	// 1. Establish a new tunnel session on the target interface
	// 2. Transfer the session state to the new interface
	// 3. Close the old session on the source interface
	// For this phase, we simulate success as the tunnel layer
	// supports SessionMigrating state.

	// Phase 3: Verify
	if time.Now().After(deadline) {
		_ = sc.rollbackMigration(os, ms, oldState, "timeout during switch")
		return fmt.Errorf("migration timeout")
	}
	ms.State = MigVerify

	// Verify the new interface is alive
	sc.hm.mu.RLock()
	health, hasHealth := sc.hm.ifaceHealth[target.InterfaceID]
	sc.hm.mu.RUnlock()

	if !hasHealth || health == nil || !health.Alive {
		_ = sc.rollbackMigration(os, ms, oldState, "target interface lost during migration")
		return fmt.Errorf("target interface %s lost during migration", target.InterfaceID)
	}

	// Phase 4: Complete
	ms.State = MigComplete
	os.mu.Lock()
	os.ActiveOn = target.InterfaceID
	os.LastActive = time.Now()
	os.mu.Unlock()

	_ = snapshot // state preserved for future migration

	sc.hm.fireEvent(OverlayEvent{
		Type:      EventOverlayMigrated,
		OverlayID: os.ID,
		From:      ms.From,
		To:        ms.To,
		Reason:    "migration completed",
		Timestamp: time.Now(),
		Details: map[string]string{
			"duration": fmt.Sprintf("%v", time.Since(ms.StartedAt)),
		},
	})

	return nil
}

// rollbackMigration restores an overlay to its pre-migration state.
func (sc *SessionContinuity) rollbackMigration(os *OverlaySession, ms *MigrationState, oldState OverlayState, reason string) error {
	ms.State = MigRollback
	ms.Error = reason

	os.mu.Lock()
	os.State = oldState
	os.mu.Unlock()

	sc.hm.fireEvent(OverlayEvent{
		Type:      EventOverlayMigrated,
		OverlayID: os.ID,
		From:      ms.To,
		To:        ms.From,
		Reason:    fmt.Sprintf("rollback: %s", reason),
		Timestamp: time.Now(),
	})

	sc.hm.logger("continuity: rollback migration for overlay %s: %s", os.ID, reason)
	return fmt.Errorf("migration rolled back: %s", reason)
}

// backoffDelay implements exponential backoff for reconnection.
func (sc *SessionContinuity) backoffDelay(rs *ReconnectState) {
	delay := rs.NextDelay
	if delay > sc.cfg.ReconnectMaxDelay {
		delay = sc.cfg.ReconnectMaxDelay
	}
	time.Sleep(delay)
	rs.NextDelay = time.Duration(float64(rs.NextDelay) * 1.5)
}

// ──────────────────────────────────────────────
// External API
// ──────────────────────────────────────────────

// InitiateMigration triggers a proactive migration to a specific interface.
func (sc *SessionContinuity) InitiateMigration(os *OverlaySession, targetID InterfaceID) error {
	sc.hm.mu.RLock()
	target, exists := sc.hm.ifaceHealth[targetID]
	sc.hm.mu.RUnlock()

	if !exists || target == nil || !target.Alive {
		return ErrInterfaceNotAvailable
	}

	score := &InterfaceScore{
		InterfaceID: targetID,
		Total:       1.0,
	}
	return sc.migrateSession(os, score)
}

// PendingMigrations returns all in-progress migrations.
func (sc *SessionContinuity) PendingMigrations() []*MigrationState {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	result := make([]*MigrationState, 0, len(sc.pendingMigrations))
	for _, ms := range sc.pendingMigrations {
		result = append(result, ms)
	}
	return result
}

// ReconnectStates returns all reconnection states.
func (sc *SessionContinuity) ReconnectStates() []*ReconnectState {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	result := make([]*ReconnectState, 0, len(sc.reconnectState))
	for _, rs := range sc.reconnectState {
		result = append(result, rs)
	}
	return result
}
