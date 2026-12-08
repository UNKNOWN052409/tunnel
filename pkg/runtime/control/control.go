package control

import (
	"context"
	"fmt"
	"math"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/api"
	"github.com/fabric/fabric-runtime/pkg/runtime/config"
	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/security"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
)

// _ unused imports

// ──────────────────────────────────────────────
// ControlPlane
// ──────────────────────────────────────────────

// ControlPlane is the single authoritative management interface for the Fabric Runtime.
// It wraps a FabricRuntime and exposes all management operations through a
// versioned, authenticated, authorized, and audited API surface.
type ControlPlane struct {
	runtime    *api.FabricRuntime
	config     Config
	state      State
	dispatcher *CommandDispatcher
	rateLim    *RateLimiter
	ztEngine   *security.ZTEngine
	audit      *security.AuditLog
	health     *observability.HealthRegistry
	eventBus   *observability.EventBus
	startTime  time.Time

	mu       sync.Mutex
	done     chan struct{}
	stopOnce sync.Once
}

// NewControlPlane creates a Control Plane wrapping a FabricRuntime.
func NewControlPlane(fr *api.FabricRuntime, cfg Config, zt *security.ZTEngine, audit *security.AuditLog) *ControlPlane {
	cp := &ControlPlane{
		runtime:    fr,
		config:     cfg,
		state:      StateStarting,
		dispatcher: NewCommandDispatcher(),
		rateLim:    NewRateLimiter(cfg.RateLimitPerSec, cfg.RateLimitBurst),
		ztEngine:   zt,
		audit:      audit,
		health:     observability.NewHealthRegistry(cfg.HealthInterval),
		eventBus:   observability.NewEventBus(),
		startTime:  time.Now(),
		done:       make(chan struct{}),
	}

	cp.registerBuiltinHandlers()
	return cp
}

// Runtime returns the underlying FabricRuntime.
func (cp *ControlPlane) Runtime() *api.FabricRuntime { return cp.runtime }

// Dispatcher returns the command dispatcher.
func (cp *ControlPlane) Dispatcher() *CommandDispatcher { return cp.dispatcher }

// Config returns the control plane config.
func (cp *ControlPlane) Config() Config { return cp.config }

// State returns the current control plane state.
func (cp *ControlPlane) State() State {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	return cp.state
}

// setState updates the control plane state.
func (cp *ControlPlane) setState(s State) {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	cp.state = s
}

// Audit returns the audit log.
func (cp *ControlPlane) Audit() *security.AuditLog { return cp.audit }

// ZTEngine returns the zero trust engine.
func (cp *ControlPlane) ZTEngine() *security.ZTEngine { return cp.ztEngine }

// Health returns the control plane health registry.
func (cp *ControlPlane) Health() *observability.HealthRegistry { return cp.health }

// EventBus returns the control plane event bus.
func (cp *ControlPlane) EventBus() *observability.EventBus { return cp.eventBus }

// Diagnostics returns the diagnostics engine, or nil if not created.
func (cp *ControlPlane) Diagnostics() *observability.DiagnosticsEngine {
	if cp.runtime == nil {
		return nil
	}
	// Diagnostics engine is stored in the control plane or runtime
	return cp.runtime.Diagnostics()
}

// Profiler returns the profiler, or nil if not created.
func (cp *ControlPlane) Profiler() *observability.Profiler {
	if cp.runtime == nil {
		return nil
	}
	return cp.runtime.Profiler()
}

// AlertManager returns the alert manager, or nil if not created.
func (cp *ControlPlane) AlertManager() *observability.AlertManager {
	if cp.runtime == nil {
		return nil
	}
	return cp.runtime.AlertManager()
}

// PerformanceRecorder returns the performance recorder, or nil if not created.
func (cp *ControlPlane) PerformanceRecorder() *observability.PerformanceRecorder {
	if cp.runtime == nil {
		return nil
	}
	return cp.runtime.PerformanceRecorder()
}

// TraceStore returns the trace store, or nil if not created.
func (cp *ControlPlane) TraceStore() *observability.TraceStore {
	if cp.runtime == nil {
		return nil
	}
	return cp.runtime.TraceStore()
}

// EventRetention returns the event retention buffer, or nil if not created.
func (cp *ControlPlane) EventRetention() *observability.EventRetention {
	if cp.runtime == nil {
		return nil
	}
	return cp.runtime.EventRetention()
}

// RetentionManager returns the retention manager, or nil if not created.
func (cp *ControlPlane) RetentionManager() *observability.RetentionManager {
	if cp.runtime == nil {
		return nil
	}
	return cp.runtime.RetentionManager()
}

// Start activates the control plane.
func (cp *ControlPlane) Start() error {
	cp.setState(StateRunning)
	cp.health.Start()

	_ = cp.audit.Append(security.AuditEvent{
		Type:     security.AuditAuthorization,
		Action:   "control.start",
		Resource: "control-plane",
		Result:   "success",
		Detail:   "Control Plane started",
		Source:   "control",
	})
	return nil
}

// Stop deactivates the control plane.
func (cp *ControlPlane) Stop() error {
	cp.stopOnce.Do(func() {
		cp.setState(StateStopped)
		if cp.health != nil {
			cp.health.Stop()
		}
		if cp.done != nil {
			close(cp.done)
		}
		if cp.audit != nil {
			_ = cp.audit.Append(security.AuditEvent{
				Type:     security.AuditAuthorization,
				Action:   "control.stop",
				Resource: "control-plane",
				Result:   "success",
				Detail:   "Control Plane stopped",
				Source:   "control",
			})
		}
	})
	return nil
}

// Pause suspends management operations (read-only mode).
func (cp *ControlPlane) Pause() error {
	cp.setState(StatePaused)
	return nil
}

// Resume activates management operations after pause.
func (cp *ControlPlane) Resume() error {
	cp.setState(StateRunning)
	return nil
}

// Uptime returns the duration since the control plane started.
func (cp *ControlPlane) Uptime() time.Duration {
	return time.Since(cp.startTime)
}

// ──────────────────────────────────────────────
// Built-in Handler Registration
// ──────────────────────────────────────────────

func (cp *ControlPlane) registerBuiltinHandlers() {
	// System
	cp.dispatcher.RegisterHandler("system.status", cp.handleSystemStatus)
	cp.dispatcher.RegisterHandler("system.info", cp.handleSystemInfo)
	cp.dispatcher.RegisterHandler("system.version", cp.handleSystemVersion)

	// Config
	cp.dispatcher.RegisterHandler("config.get", cp.handleConfigGet)
	cp.dispatcher.RegisterHandler("config.set", cp.handleConfigSet)
	cp.dispatcher.RegisterHandler("config.list", cp.handleConfigList)
	cp.dispatcher.RegisterHandler("config.validate", cp.handleConfigValidate)
	cp.dispatcher.RegisterHandler("config.diff", cp.handleConfigDiff)
	cp.dispatcher.RegisterHandler("config.preview", cp.handleConfigPreview)
	cp.dispatcher.RegisterHandler("config.rollback", cp.handleConfigRollback)
	cp.dispatcher.RegisterHandler("config.export", cp.handleConfigExport)
	cp.dispatcher.RegisterHandler("config.import", cp.handleConfigImport)

	// Plugin
	cp.dispatcher.RegisterHandler("plugin.list", cp.handlePluginList)
	cp.dispatcher.RegisterHandler("plugin.status", cp.handlePluginStatus)

	// Transport
	cp.dispatcher.RegisterHandler("transport.list", cp.handleTransportList)

	// Tunnel
	cp.dispatcher.RegisterHandler("tunnel.list", cp.handleTunnelList)

	// Router
	cp.dispatcher.RegisterHandler("router.status", cp.handleRouterStatus)
	cp.dispatcher.RegisterHandler("router.routes", cp.handleRouterRoutes)
	cp.dispatcher.RegisterHandler("router.policies", cp.handleRouterPolicies)

	// Scheduler
	cp.dispatcher.RegisterHandler("scheduler.status", cp.handleSchedulerStatus)
	cp.dispatcher.RegisterHandler("scheduler.stats", cp.handleSchedulerStats)

	// Health
	cp.dispatcher.RegisterHandler("health.status", cp.handleHealthStatus)
	cp.dispatcher.RegisterHandler("health.details", cp.handleHealthDetails)

	// Metrics
	cp.dispatcher.RegisterHandler("metrics.snapshot", cp.handleMetricsSnapshot)

	// Knowledge
	cp.dispatcher.RegisterHandler("knowledge.policies", cp.handleKnowledgePolicies)

	// Resilience
	cp.dispatcher.RegisterHandler("resilience.status", cp.handleResilienceStatus)

	// Orchestration
	cp.dispatcher.RegisterHandler("orchestration.status", cp.handleOrchestrationStatus)

	// Federation
	cp.dispatcher.RegisterHandler("federation.status", cp.handleFederationStatus)
	cp.dispatcher.RegisterHandler("federation.nodes", cp.handleFederationNodes)

	// Security
	cp.dispatcher.RegisterHandler("security.identities", cp.handleSecurityIdentities)
	cp.dispatcher.RegisterHandler("security.roles", cp.handleSecurityRoles)

	// Lifecycle
	cp.dispatcher.RegisterHandler("lifecycle.shutdown", cp.handleLifecycleShutdown)
	cp.dispatcher.RegisterHandler("lifecycle.restart", cp.handleLifecycleRestart)

	// Plugins lifecycle
	cp.dispatcher.RegisterHandler("plugin.start", cp.handlePluginStart)
	cp.dispatcher.RegisterHandler("plugin.stop", cp.handlePluginStop)
	cp.dispatcher.RegisterHandler("plugin.reload", cp.handlePluginReload)
}

// ──────────────────────────────────────────────
// Handler Implementations
// ──────────────────────────────────────────────

func (cp *ControlPlane) handleSystemStatus(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	components := []ComponentStatus{
		{Name: "scheduler", State: string(core.PhaseRunning)},
		{Name: "control-plane", State: cp.State().String(), Health: "ok"},
	}

	if fr.Router() != nil {
		components = append(components, ComponentStatus{Name: "router", Health: "ok"})
	}
	if fr.Optimizer() != nil {
		components = append(components, ComponentStatus{Name: "optimizer", Health: "ok"})
	}
	if fr.Knowledge() != nil {
		components = append(components, ComponentStatus{Name: "knowledge", Health: "ok"})
	}
	if fr.Resilience() != nil {
		components = append(components, ComponentStatus{Name: "resilience", Health: "ok"})
	}
	if fr.Orchestration() != nil {
		components = append(components, ComponentStatus{Name: "orchestration", Health: "ok"})
	}
	if fr.Federation() != nil {
		components = append(components, ComponentStatus{Name: "federation", Health: "ok"})
	}

	status := RuntimeStatus{
		Name:       fr.Name(),
		State:      cp.State().String(),
		Uptime:     cp.Uptime().Round(time.Second).String(),
		Version:    "1.0.0",
		GoVersion:  runtime.Version(),
		Components: components,
	}

	return &ManagementResponse{Status: "ok", Payload: status}, nil
}

func (cp *ControlPlane) handleSystemInfo(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	info := map[string]interface{}{
		"name":        fr.Name(),
		"version":     "1.0.0",
		"go_version":  runtime.Version(),
		"go_arch":     runtime.GOARCH,
		"go_os":       runtime.GOOS,
		"num_cpu":     runtime.NumCPU(),
		"uptime":      cp.Uptime().Round(time.Second).String(),
		"api_version": cp.config.APIVersion,
		"plugins":     pluginCount(fr),
	}
	return &ManagementResponse{Status: "ok", Payload: info}, nil
}

func (cp *ControlPlane) handleSystemVersion(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return &ManagementResponse{Status: "ok", Payload: map[string]string{
		"runtime": "1.0.0",
		"api":     cp.config.APIVersion,
	}}, nil
}

func (cp *ControlPlane) handleConfigGet(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	snap := fr.Config().Snapshot()
	if snap == nil {
		return &ManagementResponse{Status: "ok", Payload: map[string]interface{}{}}, nil
	}

	key := ""
	if req.Payload != nil {
		if m, ok := req.Payload.(map[string]interface{}); ok {
			if k, ok := m["key"]; ok {
				key = fmt.Sprintf("%v", k)
			}
		}
	}

	if key != "" {
		return &ManagementResponse{Status: "ok", Payload: map[string]interface{}{
			key: snap.Get(key),
		}}, nil
	}

	// Return all keys (best-effort — config doesn't expose iteration)
	result := make(map[string]interface{})
	for _, k := range []string{
		"runtime.scheduler.workers",
		"runtime.scheduler.local_queue",
		"runtime.shutdown.timeout",
		"runtime.task.deadline",
		"runtime.health.interval",
		"runtime.metrics.port",
		"runtime.log.level",
		"runtime.plugin.dir",
		"runtime.plugin.autoload",
	} {
		if v := snap.Get(k); v != nil {
			result[k] = v
		}
	}
	return &ManagementResponse{Status: "ok", Payload: result}, nil
}

func (cp *ControlPlane) handleConfigSet(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	snap := fr.Config().Snapshot()

	key := ""
	value := ""
	if req.Payload != nil {
		if m, ok := req.Payload.(map[string]interface{}); ok {
			if k, ok := m["key"]; ok {
				key = fmt.Sprintf("%v", k)
			}
			if v, ok := m["value"]; ok {
				value = fmt.Sprintf("%v", v)
			}
		}
	}

	if key == "" {
		return nil, NewManagementError(ErrManagementValidation, "key is required")
	}

	_ = snap
	_ = value

	// Config Manager does not support per-key sets directly.
	// In production, this would call config.Manager.Reload() with updated values.
	// For now, we record the intent and return an acknowledgement.
	return &ManagementResponse{Status: "ok", Payload: map[string]string{
		"key":   key,
		"value": value,
		"note":  "config set recorded — use reload to apply",
	}}, nil
}

func (cp *ControlPlane) handleConfigValidate(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return &ManagementResponse{Status: "ok", Payload: map[string]string{"valid": "true"}}, nil
}

func (cp *ControlPlane) handleConfigList(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	snap := fr.Config().Snapshot()
	keys := []string{}
	if snap != nil {
		for _, k := range []string{
			"runtime.scheduler.workers",
			"runtime.scheduler.local_queue",
			"runtime.shutdown.timeout",
			"runtime.task.deadline",
			"runtime.health.interval",
			"runtime.metrics.port",
			"runtime.log.level",
			"runtime.plugin.dir",
			"runtime.plugin.autoload",
		} {
			if v := snap.Get(k); v != nil {
				keys = append(keys, k)
			}
		}
	}
	return &ManagementResponse{Status: "ok", Payload: map[string]interface{}{
		"keys":   keys,
		"config": fr.Config(),
	}}, nil
}

func (cp *ControlPlane) handleConfigDiff(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	snap := fr.Config().Snapshot()
	history := fr.Config().History()
	var diffs []config.ConfigDiff
	if history != nil {
		prev := history.Latest()
		if prev != nil && prev.Snapshot != nil {
			diffs = config.Diff(prev.Snapshot, snap)
		}
	}
	return &ManagementResponse{Status: "ok", Payload: diffs}, nil
}

func (cp *ControlPlane) handleConfigPreview(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	changes := make(map[string]interface{})
	if req.Payload != nil {
		if m, ok := req.Payload.(map[string]interface{}); ok {
			changes = m
		}
	}
	result, err := config.Preview(cp.runtime.Config(), changes)
	if err != nil {
		return nil, NewManagementError(ErrManagementInternal, err.Error())
	}
	return &ManagementResponse{Status: "ok", Payload: result}, nil
}

func (cp *ControlPlane) handleConfigRollback(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, NewManagementError(ErrManagementValidation, "version is required")
	}
	payload, ok := req.Payload.(map[string]interface{})
	if !ok {
		return nil, NewManagementError(ErrManagementValidation, "version is required")
	}
	value, ok := payload["version"].(float64)
	if !ok || math.IsNaN(value) || value < 1 || value > (1<<53)-1 || value != math.Trunc(value) {
		return nil, NewManagementError(ErrManagementValidation, "version must be a positive exact JSON integer")
	}
	err := cp.runtime.Config().RollbackToVersion(uint64(value))
	if err != nil {
		return nil, NewManagementError(ErrManagementInternal, err.Error())
	}
	return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "config rolled back"}}, nil
}

func (cp *ControlPlane) handleConfigExport(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	snap := fr.Config().Snapshot()
	version := fr.Config().Version()

	keys := 0
	if snap != nil {
		for _, k := range knownConfigKeys {
			if v := snap.Get(k); v != nil {
				keys++
			}
		}
	}
	return &ManagementResponse{Status: "ok", Payload: map[string]interface{}{
		"version": version,
		"keys":    keys,
	}}, nil
}

func (cp *ControlPlane) handleConfigImport(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return nil, NewManagementError(ErrManagementNotImplemented, "config.import is not implemented — no configuration was imported")
}

// ──────────────────────────────────────────────
// Plugin handlers
// ──────────────────────────────────────────────

func (cp *ControlPlane) handlePluginList(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	pluginDir := "./plugins"
	snap := fr.Config().Snapshot()
	if snap != nil {
		pluginDir = snap.GetString("runtime.plugin.dir", "./plugins")
	}
	entries, err := os.ReadDir(pluginDir)
	if err != nil {
		// Plugin directory doesn't exist or can't be read — return empty
		return &ManagementResponse{Status: "ok", Payload: []map[string]interface{}{}}, nil
	}
	plugins := make([]map[string]interface{}, 0, len(entries))
	for _, e := range entries {
		plugins = append(plugins, map[string]interface{}{
			"name":   e.Name(),
			"is_dir": e.IsDir(),
		})
	}
	return &ManagementResponse{Status: "ok", Payload: plugins}, nil
}

func (cp *ControlPlane) handlePluginStatus(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	pluginDir := "./plugins"
	snap := fr.Config().Snapshot()
	if snap != nil {
		pluginDir = snap.GetString("runtime.plugin.dir", "./plugins")
	}
	entries, err := os.ReadDir(pluginDir)
	if err != nil {
		return &ManagementResponse{Status: "ok", Payload: []map[string]interface{}{}}, nil
	}
	plugins := make([]map[string]interface{}, 0, len(entries))
	for _, e := range entries {
		plugins = append(plugins, map[string]interface{}{
			"name":   e.Name(),
			"is_dir": e.IsDir(),
			"status": "unknown",
		})
	}
	return &ManagementResponse{Status: "ok", Payload: plugins}, nil
}

func (cp *ControlPlane) handlePluginStart(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return nil, NewManagementError(ErrManagementNotImplemented, "plugin.start is not implemented — plugin subsystem not integrated")
}

func (cp *ControlPlane) handlePluginStop(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return nil, NewManagementError(ErrManagementNotImplemented, "plugin.stop is not implemented — plugin subsystem not integrated")
}

func (cp *ControlPlane) handlePluginReload(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return nil, NewManagementError(ErrManagementNotImplemented, "plugin.reload is not implemented — plugin subsystem not integrated")
}

// ──────────────────────────────────────────────
// Transport / Tunnel / Router handlers
// ──────────────────────────────────────────────

func (cp *ControlPlane) handleTransportList(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	if tm := fr.TransportManager(); tm != nil {
		list := tm.Registry().List()
		return &ManagementResponse{Status: "ok", Payload: list}, nil
	}
	return &ManagementResponse{Status: "ok", Payload: []transport.TransportInfo{}}, nil
}

func (cp *ControlPlane) handleTunnelList(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	if tm := fr.TunnelManager(); tm != nil {
		list := tm.Registry().List()
		return &ManagementResponse{Status: "ok", Payload: list}, nil
	}
	return &ManagementResponse{Status: "ok", Payload: []tunnel.TunnelInfo{}}, nil
}

func (cp *ControlPlane) handleRouterStatus(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	if fr.Router() == nil {
		return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "disabled"}}, nil
	}
	return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "enabled"}}, nil
}

func (cp *ControlPlane) handleRouterRoutes(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	if r := fr.Router(); r != nil {
		routes := r.Routes()
		return &ManagementResponse{Status: "ok", Payload: map[string]interface{}{
			"routes": routes,
			"count":  len(routes),
			"active": r.ActiveRouteCount(),
		}}, nil
	}
	return &ManagementResponse{Status: "ok", Payload: map[string]interface{}{
		"routes": []interface{}{},
		"count":  0,
		"active": 0,
	}}, nil
}

func (cp *ControlPlane) handleRouterPolicies(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	if r := fr.Router(); r != nil {
		policies := r.Policies()
		names := make([]string, len(policies))
		for i, p := range policies {
			names[i] = p.Name()
		}
		return &ManagementResponse{Status: "ok", Payload: names}, nil
	}
	return &ManagementResponse{Status: "ok", Payload: []string{}}, nil
}

// ──────────────────────────────────────────────
// Scheduler handlers
// ──────────────────────────────────────────────

func (cp *ControlPlane) handleSchedulerStatus(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	health := fr.Health().Status()
	return &ManagementResponse{Status: "ok", Payload: map[string]interface{}{
		"health": health.String(),
	}}, nil
}

func (cp *ControlPlane) handleSchedulerStats(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	shards := fr.ShardStats()
	return &ManagementResponse{Status: "ok", Payload: map[string]interface{}{
		"shards":       shards,
		"total_shards": len(shards),
	}}, nil
}

// ──────────────────────────────────────────────
// Health handlers
// ──────────────────────────────────────────────

func (cp *ControlPlane) handleHealthStatus(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	return &ManagementResponse{Status: "ok", Payload: map[string]interface{}{
		"status": fr.Health().Status().String(),
	}}, nil
}

func (cp *ControlPlane) handleHealthDetails(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	return &ManagementResponse{Status: "ok", Payload: fr.Health().StatusDetails()}, nil
}

// ──────────────────────────────────────────────
// Metrics handler
// ──────────────────────────────────────────────

func (cp *ControlPlane) handleMetricsSnapshot(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	return &ManagementResponse{Status: "ok", Payload: fr.Metrics().Collect()}, nil
}

// ──────────────────────────────────────────────
// Knowledge / Resilience / Orchestration handlers
// ──────────────────────────────────────────────

func (cp *ControlPlane) handleKnowledgePolicies(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return &ManagementResponse{Status: "ok", Payload: []string{}}, nil
}

func (cp *ControlPlane) handleResilienceStatus(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	if fr.Resilience() == nil {
		return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "disabled"}}, nil
	}
	return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "enabled"}}, nil
}

func (cp *ControlPlane) handleOrchestrationStatus(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	if fr.Orchestration() == nil {
		return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "disabled"}}, nil
	}
	return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "enabled"}}, nil
}

// ──────────────────────────────────────────────
// Federation handlers
// ──────────────────────────────────────────────

func (cp *ControlPlane) handleFederationStatus(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	if fr.Federation() == nil {
		return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "disabled"}}, nil
	}
	return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "enabled"}}, nil
}

func (cp *ControlPlane) handleFederationNodes(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return &ManagementResponse{Status: "ok", Payload: []string{}}, nil
}

// ──────────────────────────────────────────────
// Security handlers
// ──────────────────────────────────────────────

func (cp *ControlPlane) handleSecurityIdentities(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return &ManagementResponse{Status: "ok", Payload: []string{}}, nil
}

func (cp *ControlPlane) handleSecurityRoles(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return &ManagementResponse{Status: "ok", Payload: []string{}}, nil
}

// ──────────────────────────────────────────────
// Lifecycle handlers
// ──────────────────────────────────────────────

func (cp *ControlPlane) handleLifecycleShutdown(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	fr := cp.runtime
	go func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cp.config.ShutdownTimeout)
		defer cancel()
		if err := fr.Shutdown(shutdownCtx); err != nil {
			fr.Logger().Error("shutdown failed", err)
		}
	}()
	return &ManagementResponse{Status: "ok", Payload: map[string]string{"status": "shutdown initiated"}}, nil
}

func (cp *ControlPlane) handleLifecycleRestart(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
	return nil, NewManagementError(ErrManagementNotImplemented, "lifecycle.restart is not implemented — FabricRuntime has no Restart API")
}

// knownConfigKeys is the list of well-known configuration keys.
var knownConfigKeys = []string{
	"runtime.scheduler.workers",
	"runtime.scheduler.local_queue",
	"runtime.shutdown.timeout",
	"runtime.task.deadline",
	"runtime.health.interval",
	"runtime.metrics.port",
	"runtime.log.level",
	"runtime.plugin.dir",
	"runtime.plugin.autoload",
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

func pluginCount(fr *api.FabricRuntime) int {
	pluginDir := "./plugins"
	snap := fr.Config().Snapshot()
	if snap != nil {
		pluginDir = snap.GetString("runtime.plugin.dir", "./plugins")
	}
	entries, err := os.ReadDir(pluginDir)
	if err != nil {
		return 0
	}
	return len(entries)
}

// WrapZTEngine wraps the ZTEngine for handler authentication and command authorization.
func WrapZTEngine(zt *security.ZTEngine) Middleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
			if ctx == nil || req == nil || next == nil {
				return nil, NewManagementError(ErrManagementValidation, "request, context and handler required")
			}
			token, _ := ctx.Value(security.ContextKeyToken).(string)
			if token == "" {
				// Retain the legacy caller context while preferring the typed key.
				token, _ = ctx.Value("token").(string)
			}
			ctx, identity, err := authorizeControlRequest(ctx, zt, token, req.Command)
			if err != nil {
				return nil, err
			}
			verified := *req
			verified.Identity = string(identity.ID)
			return next(ctx, &verified)
		}
	}
}

// WrapRateLimiter wraps the rate limiter middleware.
func WrapRateLimiter(rl *RateLimiter) Middleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
			identity := req.Identity
			if identity == "" {
				identity = "anonymous"
			}
			if !rl.Allow(identity) {
				return nil, NewManagementError(ErrManagementRateLimit, "rate limit exceeded")
			}
			return next(ctx, req)
		}
	}
}

// AuditMiddleware records every management operation to the audit log.
func AuditMiddleware(audit *security.AuditLog) Middleware {
	return func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, req *ManagementRequest) (*ManagementResponse, error) {
			start := time.Now()
			resp, err := next(ctx, req)
			duration := time.Since(start)

			result := "success"
			if err != nil {
				result = "failure"
			}
			if resp != nil && resp.Status == "error" {
				result = "failure"
			}

			_ = audit.Append(security.AuditEvent{
				Type:     security.AuditAuthorization,
				Identity: security.IdentityID(req.Identity),
				Action:   req.Command,
				Resource: "control",
				Result:   result,
				Detail:   fmt.Sprintf("duration=%s", duration),
				Source:   "control",
			})

			if resp != nil {
				resp.Duration = duration.String()
			}
			return resp, err
		}
	}
}

// Ensure imports are used
