package orchestrator

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

// SystemMode represents the overall runtime operating mode.
type SystemMode int32

const (
	ModeNormal   SystemMode = 0
	ModeDegraded SystemMode = 1
	ModeRecovery SystemMode = 2
	ModeSafe     SystemMode = 3
	ModeEmergency SystemMode = 4
)

func (m SystemMode) String() string {
	switch m {
	case ModeNormal:
		return "NORMAL"
	case ModeDegraded:
		return "DEGRADED"
	case ModeRecovery:
		return "RECOVERY"
	case ModeSafe:
		return "SAFE"
	case ModeEmergency:
		return "EMERGENCY"
	default:
		return "UNKNOWN"
	}
}

// HealthConfig configures health monitoring parameters.
type HealthConfig struct {
	CheckInterval    time.Duration
	HeartbeatTimeout time.Duration
	LatencyThreshold time.Duration
	MaxFailures      int
	MaxRestarts      int
}

// DefaultHealthConfig returns sensible health defaults.
func DefaultHealthConfig() HealthConfig {
	return HealthConfig{
		CheckInterval:    15 * time.Second,
		HeartbeatTimeout: 30 * time.Second,
		LatencyThreshold: 1 * time.Second,
		MaxFailures:      3,
		MaxRestarts:      5,
	}
}

// HealthSupervisor monitors registered component health and triggers events.
type HealthSupervisor struct {
	registry     *Registry
	eventBus     *EventBus
	cfg          HealthConfig
	mode         atomic.Int32
	mu           sync.Mutex
	stopCh       chan struct{}
	done         chan struct{}
	started      atomic.Bool
}

// NewHealthSupervisor creates a health supervisor.
func NewHealthSupervisor(registry *Registry, eventBus *EventBus, cfg HealthConfig) *HealthSupervisor {
	return &HealthSupervisor{
		registry: registry,
		eventBus: eventBus,
		cfg:      cfg,
		stopCh:   make(chan struct{}),
		done:     make(chan struct{}),
	}
}

// Start background health monitoring.
func (hs *HealthSupervisor) Start() {
	if hs.started.Swap(true) {
		return
	}
	hs.stopCh = make(chan struct{})
	hs.done = make(chan struct{})
	go hs.loop()
}

// Stop health monitoring.
func (hs *HealthSupervisor) Stop() {
	if !hs.started.Swap(false) {
		return
	}
	close(hs.stopCh)
	<-hs.done
}

func (hs *HealthSupervisor) loop() {
	defer close(hs.done)
	ticker := time.NewTicker(hs.cfg.CheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-hs.stopCh:
			return
		case <-ticker.C:
			hs.checkAll()
		}
	}
}

func (hs *HealthSupervisor) checkAll() {
	descs := hs.registry.Snapshot()
	for _, d := range descs {
		if d.State == StateStopped || d.State == StateUnregistered {
			continue
		}
		c, ok := hs.registry.Get(d.ID)
		if !ok {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), hs.cfg.LatencyThreshold)
		h := c.Health(ctx)
		cancel()
		hs.registry.UpdateHealth(d.ID, h)

		// Record latency.
		lat := time.Since(d.LastHeartbeat)
		if lat > hs.cfg.HeartbeatTimeout {
			hs.registry.RecordFailure(d.ID)
			hs.registry.SetError(d.ID, fmt.Sprintf("heartbeat timeout: %v", lat))
			hs.registry.UpdateHealth(d.ID, core.HealthCritical)

			hs.eventBus.Emit(Event{
				Type:      EventHealthChanged,
				Component: d.ID,
				Timestamp: time.Now(),
				Error:     fmt.Errorf("health degraded: %v", lat),
			})
		}

		if h != core.HealthOK {
			hs.eventBus.Emit(Event{
				Type:      EventHealthChanged,
				Component: d.ID,
				Payload:   h,
				Timestamp: time.Now(),
			})
		}
	}
}

// Mode returns the current system mode.
func (hs *HealthSupervisor) Mode() SystemMode {
	return SystemMode(hs.mode.Load())
}

// SetMode atomically sets the system mode.
func (hs *HealthSupervisor) SetMode(m SystemMode) {
	if old := SystemMode(hs.mode.Swap(int32(m))); old != m {
		hs.eventBus.Emit(Event{
			Type:      EventModeChanged,
			Payload:   m,
			Timestamp: time.Now(),
		})
	}
}
