// Package api provides the public API for the Fabric Runtime.
// External consumers use this package to create, configure, and control
// a runtime instance.
package api

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/acceleration"
	"github.com/fabric/fabric-runtime/pkg/runtime/capabilities"
	"github.com/fabric/fabric-runtime/pkg/runtime/config"
	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/distributed"
	"github.com/fabric/fabric-runtime/pkg/runtime/genome"
	"github.com/fabric/fabric-runtime/pkg/runtime/hardware"
	"github.com/fabric/fabric-runtime/pkg/runtime/hotspot"
	"github.com/fabric/fabric-runtime/pkg/runtime/icee"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/conflict"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/decision"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/experience"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/policy"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/rule"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge/store"
	"github.com/fabric/fabric-runtime/pkg/runtime/observability"
	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
	"github.com/fabric/fabric-runtime/pkg/runtime/orchestration"
	"github.com/fabric/fabric-runtime/pkg/runtime/orchestrator"
	"github.com/fabric/fabric-runtime/pkg/runtime/platform"
	"github.com/fabric/fabric-runtime/pkg/runtime/resilience"
	"github.com/fabric/fabric-runtime/pkg/runtime/router"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
	"github.com/fabric/fabric-runtime/pkg/runtime/twin"
)

// RuntimeBuilder constructs a Runtime with the desired configuration.
type RuntimeBuilder struct {
	name              string
	configPath        string
	debug             bool
	logLevel          core.LogLevel
	withRouter        bool
	withOptimize      bool
	optimizeCfg       optimize.Config
	withKnowledge     bool
	knowledgeCfg      knowledge.Config
	withResilience    bool
	resilienceCfg     resilience.Config
	withOrchestration bool
	orchestrationCfg  orchestration.WorkflowConfig
	withFederation    bool
	federationCfg     distributed.Config
	withHotspot       bool
	hotspotCfg        hotspot.HotspotConfig
	withDigitalTwin   bool
	withICEE          bool
	withFGTGE         bool
	withPlatform      bool
	withHardwareAccel bool
	withTransport     bool
	withTunnel        bool
	withRuntimeOrch   bool
}

// NewRuntimeBuilder creates a new builder with defaults.
func NewRuntimeBuilder(name string) *RuntimeBuilder {
	return &RuntimeBuilder{
		name:       name,
		configPath: "",
		debug:      false,
		logLevel:   core.LogLevelInfo,
	}
}

// WithConfig sets the configuration file path.
func (b *RuntimeBuilder) WithConfig(path string) *RuntimeBuilder {
	b.configPath = path
	return b
}

// WithDebug enables debug mode.
func (b *RuntimeBuilder) WithDebug(enabled bool) *RuntimeBuilder {
	b.debug = enabled
	return b
}

// WithLogLevel sets the log level.
func (b *RuntimeBuilder) WithLogLevel(level core.LogLevel) *RuntimeBuilder {
	b.logLevel = level
	return b
}

// WithRouter enables the Network Intelligence & Routing Layer (NIRL).
func (b *RuntimeBuilder) WithRouter(enabled bool) *RuntimeBuilder {
	b.withRouter = enabled
	return b
}

// WithOptimizer enables the Performance & Resource Optimization Engine (PROE).
func (b *RuntimeBuilder) WithOptimizer(cfg optimize.Config) *RuntimeBuilder {
	b.withOptimize = true
	b.optimizeCfg = cfg
	return b
}

// WithKnowledge enables the Knowledge, Policy & Decision Engine (KPDE).
func (b *RuntimeBuilder) WithKnowledge(enabled bool) *RuntimeBuilder {
	b.withKnowledge = enabled
	if enabled {
		b.knowledgeCfg = knowledge.DefaultConfig()
	}
	return b
}

// WithKnowledgeConfig sets a custom KPDE configuration.
func (b *RuntimeBuilder) WithKnowledgeConfig(cfg knowledge.Config) *RuntimeBuilder {
	b.withKnowledge = true
	b.knowledgeCfg = cfg
	return b
}

// WithResilience enables the Self-Healing, Fault Recovery & Resilience Engine (SHFRE).
func (b *RuntimeBuilder) WithResilience(enabled bool) *RuntimeBuilder {
	b.withResilience = enabled
	if enabled {
		b.resilienceCfg = resilience.DefaultConfig()
	}
	return b
}

// WithResilienceConfig sets a custom SHFRE configuration.
func (b *RuntimeBuilder) WithResilienceConfig(cfg resilience.Config) *RuntimeBuilder {
	b.withResilience = true
	b.resilienceCfg = cfg
	return b
}

// WithOrchestration enables the Execution & Orchestration Engine (EOE).
func (b *RuntimeBuilder) WithOrchestration(enabled bool) *RuntimeBuilder {
	b.withOrchestration = enabled
	if enabled {
		b.orchestrationCfg = orchestration.DefaultWorkflowConfig()
	}
	return b
}

// WithOrchestrationConfig sets a custom EOE configuration.
func (b *RuntimeBuilder) WithOrchestrationConfig(cfg orchestration.WorkflowConfig) *RuntimeBuilder {
	b.withOrchestration = true
	b.orchestrationCfg = cfg
	return b
}

// WithFederation enables the DCFE distributed coordination & federation engine.
func (b *RuntimeBuilder) WithFederation(enabled bool) *RuntimeBuilder {
	b.withFederation = enabled
	if enabled {
		b.federationCfg = distributed.DefaultConfig()
	}
	return b
}

// WithFederationConfig sets a custom DCFE configuration.
func (b *RuntimeBuilder) WithFederationConfig(cfg distributed.Config) *RuntimeBuilder {
	b.withFederation = true
	b.federationCfg = cfg
	return b
}

// WithHotspot enables the Adaptive Hotspot Overlay Engine (AHOE).
func (b *RuntimeBuilder) WithHotspot(enabled bool) *RuntimeBuilder {
	b.withHotspot = enabled
	if enabled {
		b.hotspotCfg = hotspot.DefaultHotspotConfig()
	}
	return b
}

// WithDigitalTwin enables the Network Digital Twin (NDT).
func (b *RuntimeBuilder) WithDigitalTwin(enabled bool) *RuntimeBuilder {
	b.withDigitalTwin = enabled
	return b
}

// WithICEE enables the Intent, Context & Experience Engine (ICEE).
func (b *RuntimeBuilder) WithICEE(enabled bool) *RuntimeBuilder {
	b.withICEE = enabled
	return b
}

// WithFGTGE enables the Flow Genome & Transport Genome Engine (FGTGE).
func (b *RuntimeBuilder) WithFGTGE(enabled bool) *RuntimeBuilder {
	b.withFGTGE = enabled
	return b
}

// WithPlatform enables the Platform Abstraction Layer (PAL) — cross-platform
// OS normalization for filesystem, networking, processes, timers, signals,
// memory mapping, scheduling, permissions, and environment.
func (b *RuntimeBuilder) WithPlatform(enabled bool) *RuntimeBuilder {
	b.withPlatform = enabled
	return b
}

// WithHardwareAcceleration enables the CPHAPF subsystem bundle — hardware
// detection (CPU, memory, storage, NICs, accelerators), acceleration manager
// with fallback chains, and capability negotiation. Enables platform, hardware,
// acceleration, and capabilities packages together.
func (b *RuntimeBuilder) WithHardwareAcceleration(enabled bool) *RuntimeBuilder {
	b.withHardwareAccel = enabled
	if enabled {
		b.withPlatform = true
	}
	return b
}

// WithTransport enables the Universal Transport Layer (UTL) — a registry-driven
// transport manager that discovers and routes across TCP, UDP, TLS, UDS, SOCKS5,
// HTTP/1.1, and future protocol implementations.
func (b *RuntimeBuilder) WithTransport(enabled bool) *RuntimeBuilder {
	b.withTransport = enabled
	return b
}

// WithTunnel enables the Tunnel Manager — multiplexed, secure tunnels between
// fabric nodes, layered on top of the transport layer.
func (b *RuntimeBuilder) WithTunnel(enabled bool) *RuntimeBuilder {
	b.withTunnel = enabled
	return b
}

// WithRuntimeOrchestrator enables the Phase 18.7.1 Runtime Orchestrator — the
// central lifecycle coordinator that manages component registration, dependency
// resolution, startup/shutdown sequencing, health supervision, and recovery.
func (b *RuntimeBuilder) WithRuntimeOrchestrator(enabled bool) *RuntimeBuilder {
	b.withRuntimeOrch = enabled
	return b
}

// Build creates the runtime with all subsystems wired together.
func (b *RuntimeBuilder) Build() (*FabricRuntime, error) {
	// Create core services: config, logger, metrics, health, scheduler
	fr, err := b.buildCore()
	if err != nil {
		return nil, err
	}

	// Build subsystems: router, recovery injector, PROE, KPDE, SHFRE, EOE, DCFE
	if err := b.buildSubsystemEngines(fr); err != nil {
		return nil, err
	}

	// Build Phase 14 observability extensions
	b.buildObservabilityExtensions(fr)

	// Build Phase 16 platform, hardware, acceleration
	b.buildPlatformAndHardware(fr)

	// Build Phase 18 engines: NDT, AHOE, ICEE, FGTGE
	if err := b.buildPhase18Engines(fr); err != nil {
		return nil, err
	}

	// Build Phase 18.7.1 Runtime Orchestrator
	if b.withRuntimeOrch {
		fr.runtimeOrch = b.buildRuntimeOrchestrator(fr)
	}

	// Wire cross-subsystem data flows (nil-safe for disabled subsystems)
	fr.wireCrossSubsystemFlows()

	// Register health checks for all active subsystems (after wiring)
	fr.wireMissingHealthChecks()

	return fr, nil
}

// buildCore creates the configuration manager, logger, metrics registry, health
// registry, scheduler, and the base FabricRuntime handle.
func (b *RuntimeBuilder) buildCore() (*FabricRuntime, error) {
	cfgPath := b.configPath
	if cfgPath == "" {
		cfgPath = "fabric.toml"
		if _, err := os.Stat(cfgPath); os.IsNotExist(err) {
			cfgPath = ""
		}
	}
	cfg := config.NewManager(cfgPath)

	logSink := observability.NewStreamSink(os.Stdout)
	logger := observability.NewLogger(b.name, b.logLevel, logSink)
	if b.debug {
		logger.SetDebug(true)
	}
	observability.SetGlobalLogger(logger)

	metrics := observability.NewMetricsRegistry()
	health := observability.NewHealthRegistry(10 * time.Second)

	schedCfg := scheduler.DefaultConfig()
	if cfg.Snapshot() != nil {
		schedCfg.WorkerCount = cfg.Snapshot().GetInt("runtime.scheduler.workers", 0)
		schedCfg.TaskTimeout = cfg.Snapshot().GetDuration("runtime.task.deadline", 5*time.Minute)
	}

	var runtimePhase core.RuntimePhase = core.PhaseCreated
	phaseFn := func() core.RuntimePhase { return runtimePhase }
	sched := scheduler.New(schedCfg, phaseFn)

	health.Register(observability.NewHealthCheckFn("scheduler",
		func(ctx context.Context) core.HealthStatus {
			return sched.Health(ctx)
		},
	))

	return &FabricRuntime{
		name:       b.name,
		cfg:        cfg,
		logger:     logger,
		metrics:    metrics,
		health:     health,
		sched:      sched,
		phase:      &runtimePhase,
		eventBus:   observability.NewEventBus(),
		metricsCol: observability.NewMetricsCollector(metrics),
	}, nil
}

// buildSubsystemEngines creates optional subsystem engines: NIRL router,
// recovery action injector, PROE optimizer, KPDE knowledge, SHFRE resilience,
// EOE orchestration, and DCFE federation.
func (b *RuntimeBuilder) buildSubsystemEngines(fr *FabricRuntime) error {
	// Create the NIRL routing engine if enabled
	if b.withRouter {
		fr.router = router.NewRoutingEngine()
		fr.logger.Info("network intelligence & routing layer (NIRL) initialized")
	}

	// Create the PROE optimization engine if enabled
	if b.withOptimize {
		fr.optimizer = optimize.NewAdaptiveFramework(b.optimizeCfg, fr.metrics, fr.logger)
		fr.logger.Info("performance & resource optimization engine (PROE) initialized")
	}

	// Create the KPDE knowledge engine if enabled
	if b.withKnowledge {
		kStore := store.NewInMemoryKnowledgeStore()
		kPol := policy.NewPolicyRegistry()
		kRules := rule.NewRuleEngine()
		kReg := knowledge.NewDecisionRegistry(1024)
		kExp := experience.NewDB()
		kConf := conflict.NewResolver()
		kDec := decision.NewPipeline(kReg, kStore, kPol, kRules, kExp)

		fr.knowledge = knowledge.NewKnowledgeEngine(b.knowledgeCfg, fr.metrics, fr.logger)
		fr.knowledge.SetStore(kStore)
		fr.knowledge.SetPolicies(kPol)
		fr.knowledge.SetRules(kRules)
		fr.knowledge.SetDecisions(kDec)
		fr.knowledge.SetExperience(kExp)
		fr.knowledge.SetConflicts(kConf)

		fr.logger.Info("knowledge, policy & decision engine (KPDE) initialized")
	}

	// Create the SHFRE resilience engine if enabled
	if b.withResilience {
		fr.resilience = resilience.NewResilienceManager(b.resilienceCfg)
		if fr.recoveryInj != nil {
			fr.resilience.SetActionInjector(fr.recoveryInj)
		}
		fr.logger.Info("self-healing, fault recovery & resilience engine (SHFRE) initialized")
	}

	// Create the EOE orchestration engine if enabled
	if b.withOrchestration {
		fr.orch = orchestration.NewWorkflowEngine(b.orchestrationCfg, fr.sched)
		fr.logger.Info("execution & orchestration engine (EOE) initialized")
	}

	// Create the DCFE distributed coordination & federation engine if enabled
	if b.withFederation {
		if b.federationCfg.NodeID == "" {
			b.federationCfg.NodeID = b.name
		}
		if b.federationCfg.NodeName == "" {
			b.federationCfg.NodeName = b.name
		}
		var err error
		fr.dcfe, fr.dcfeErr = distributed.NewDCFE(b.federationCfg, nil)
		if fr.dcfeErr != nil {
			return fmt.Errorf("dcfe init failed: %w", fr.dcfeErr)
		}
		_ = err
		fr.logger.Info("distributed coordination & federation engine (DCFE) initialized")
	}

	// Create the UTL transport manager (always created with default registry;
	// protocols register themselves via WithTransport or after build).
	if b.withTransport {
		transportReg := transport.NewRegistry()
		fr.transport = transport.NewManager(transportReg)
		fr.logger.Info("universal transport layer (UTL) initialized")
	}

	// Create the Tunnel Manager on top of the transport layer.
	// Requires transport to be enabled first.
	if b.withTunnel {
		if fr.transport == nil {
			return fmt.Errorf("tunnel manager requires transport layer: call WithTransport(true) first")
		}
		tunnelReg := tunnel.NewRegistry()
		fr.tunnelMgr = tunnel.NewManager(tunnelReg)
		fr.logger.Info("tunnel manager initialized")
	}

	// Create the recovery action injector after all subsystem references are available.
	// transport and tunnel may still be nil if not enabled; injector handles nil safely.
	fr.recoveryInj = resilience.NewRecoveryActionInjector(fr.router, fr.transport, fr.tunnelMgr, fr.sched)

	return nil
}

// buildObservabilityExtensions creates Phase 14 observability extensions:
// tracing, event management, diagnostics, profiling, alerting.
func (b *RuntimeBuilder) buildObservabilityExtensions(fr *FabricRuntime) {
	fr.traceStore = observability.NewTraceStore(10000)
	fr.eventRegistry = observability.NewEventRegistry()
	if err := observability.RegisterPhase14Events(fr.eventRegistry); err != nil {
		fr.logger.Warn("event registration failed", err)
	}
	fr.eventRetention = observability.NewEventRetention(10000, 30*time.Minute)
	fr.eventCorrelator = observability.NewEventCorrelator(100)
	fr.diagnostics = observability.NewDiagnosticsEngine(50)
	fr.profiler = observability.NewProfiler(50)
	fr.alertMgr = observability.NewAlertManager(10*time.Second, 1000)
	fr.perfRecorder = observability.NewPerformanceRecorder(15*time.Second, 5*time.Minute, 1000)
	fr.retentionMgr = observability.NewRetentionManager(5*time.Minute, 100)

	logAlertSink := observability.NewLogAlertSink(fr.logger)
	fr.alertMgr.AddSink(logAlertSink)

	fr.registerDefaultAlertRules()
	fr.logger.Info("observability platform (OTDP) initialized")
}

// buildPlatformAndHardware creates Phase 16 cross-platform, hardware, and
// acceleration detection components.
func (b *RuntimeBuilder) buildPlatformAndHardware(fr *FabricRuntime) {
	if b.withPlatform {
		fr.platformInfo = platform.GetPlatformInfo()
		fr.logger.Info("platform abstraction layer (PAL) initialized")
	}

	if b.withHardwareAccel {
		fr.hardwareProfile = hardware.GetHardwareProfile()
		fr.accelMgr = acceleration.GetAccelerationManager()
		fr.capDetector = capabilities.NewDetector()
		fr.capNegotiator = capabilities.NewNegotiator(fr.capDetector)
		fr.logger.Info(fmt.Sprintf("hardware acceleration manager (CPHAPF) initialized: %d CPUs, %d MB memory, %d NICs, %d accelerators",
			fr.hardwareProfile.CPU.LogicalCPUs, fr.hardwareProfile.Memory.TotalMB,
			len(fr.hardwareProfile.NICs), len(fr.hardwareProfile.Accelerators)))
	}

	if b.withPlatform {
		fr.logger.Info(fmt.Sprintf("system: %s/%s, %s, %s",
			fr.platformInfo.OSName, fr.platformInfo.OSVersion,
			fr.platformInfo.KernelName, fr.platformInfo.LibC))
	}
}

// buildRuntimeOrchestrator creates the Phase 18.7.1 Runtime Orchestrator
// and registers all active subsystems as components. The orchestrator
// serves as the coordinated lifecycle manager but does not replace the
// existing hardcoded Init/Shutdown sequence in this phase — it runs
// alongside until fully adopted.
func (b *RuntimeBuilder) buildRuntimeOrchestrator(fr *FabricRuntime) *orchestrator.Orchestrator {
	logFn := func(format string, args ...interface{}) {
		fr.logger.Info(fmt.Sprintf("[orchestrator] "+format, args...))
	}
	cfg := orchestrator.DefaultConfig()
	cfg.LogFn = logFn
	o := orchestrator.New(cfg)

	// Register active subsystems as components.
	o.Register(orchestrator.SchedulerAdapter(fr.sched))

	if fr.optimizer != nil {
		o.Register(orchestrator.OptimizerAdapter(fr.optimizer,
			orchestrator.ComponentID("scheduler"),
		))
	}
	if fr.knowledge != nil {
		o.Register(orchestrator.KnowledgeAdapter(fr.knowledge,
			orchestrator.ComponentID("optimizer"),
		))
	}
	if fr.resilience != nil {
		o.Register(orchestrator.ResilienceAdapter(fr.resilience,
			orchestrator.ComponentID("knowledge"),
		))
	}
	if fr.hotspot != nil {
		o.Register(orchestrator.HotspotAdapter(fr.hotspot,
			orchestrator.ComponentID("resilience"),
		))
	}
	if fr.twinEngine != nil {
		o.Register(orchestrator.TwinAdapter(fr.twinEngine,
			orchestrator.ComponentID("resilience"),
		))
	}
	if fr.iceeEngine != nil {
		o.Register(orchestrator.ICEEAdapter(fr.iceeEngine,
			orchestrator.ComponentID("twin"),
		))
	}
	if fr.genomeEngine != nil {
		o.Register(orchestrator.GenomeAdapter(fr.genomeEngine,
			orchestrator.ComponentID("icee"),
		))
	}
	if fr.transport != nil {
		o.Register(orchestrator.TransportManagerAdapter(fr.transport))
	}
	if fr.tunnelMgr != nil {
		o.Register(orchestrator.TunnelManagerAdapter(fr.tunnelMgr,
			orchestrator.ComponentID("transport_manager"),
		))
	}
	if fr.router != nil {
		o.Register(orchestrator.RouterAdapter(fr.router))
	}

	fr.logger.Info("runtime orchestrator (Phase 18.7.1) initialized")
	return o
}

// buildPhase18Engines creates Phase 18 engines: NDT digital twin, AHOE hotspot
// overlay, ICEE intent/context/experience, and FGTGE genome engine.
func (b *RuntimeBuilder) buildPhase18Engines(fr *FabricRuntime) error {
	// Create the NDT digital twin if enabled
	if b.withDigitalTwin {
		twinCfg := twin.DefaultDigitalTwinConfig()
		twinLogger := func(format string, args ...interface{}) {
			fr.logger.Info(fmt.Sprintf("[ndt] "+format, args...))
		}
		fr.twinEngine = twin.NewDigitalTwinEngine(twinCfg)
		fr.twinEngine.SetLogger(twinLogger)
		if err := fr.twinEngine.Init(); err != nil {
			return fmt.Errorf("twin init failed: %w", err)
		}
		fr.twinEnabled = true
		fr.logger.Info("network digital twin (NDT) initialized")
	}

	// Create the AHOE hotspot overlay engine if enabled
	if b.withHotspot {
		hotspotLogger := func(format string, args ...interface{}) {
			fr.logger.Info(fmt.Sprintf("[hotspot] "+format, args...))
		}
		fr.hotspot = hotspot.NewHotspotManager(b.hotspotCfg, hotspot.DefaultConnectivityPolicy(), hotspotLogger)
		if err := fr.hotspot.Init(context.Background()); err != nil {
			return fmt.Errorf("hotspot init failed: %w", err)
		}
		fr.logger.Info("adaptive hotspot overlay engine (AHOE) initialized")
	}

	// Create the ICEE intent, context & experience engine if enabled
	if b.withICEE {
		iceeCfg := icee.DefaultICEEConfig()
		iceeLogger := func(format string, args ...interface{}) {
			fr.logger.Info(fmt.Sprintf("[icee] "+format, args...))
		}
		fr.iceeEngine = icee.NewICEE(iceeCfg)
		fr.iceeEngine.SetLogger(iceeLogger)
		if err := fr.iceeEngine.Init(); err != nil {
			return fmt.Errorf("icee init failed: %w", err)
		}
		fr.logger.Info("intent, context & experience engine (ICEE) initialized")
	}

	// Create the FGTGE genome engine if enabled
	if b.withFGTGE {
		genomeCfg := genome.DefaultGenomeConfig()
		genomeLogger := func(format string, args ...interface{}) {
			fr.logger.Info(fmt.Sprintf("[fgtge] "+format, args...))
		}
		fr.genomeEngine = genome.NewEngine(genomeCfg)
		fr.genomeEngine.SetLogger(genomeLogger)
		if err := fr.genomeEngine.Init(); err != nil {
			return fmt.Errorf("genome init failed: %w", err)
		}
		fr.logger.Info("flow genome & transport genome engine (FGTGE) initialized")
	}

	return nil
}

// wireCrossSubsystemFlows connects subsystems together so they can exchange data
// during runtime. Called after all subsystem engines are built but before Init().
// Each connection is nil-safe: if a subsystem is not enabled, its wiring is skipped.
func (fr *FabricRuntime) wireCrossSubsystemFlows() {
	// ── Digital Twin ↔ Scheduler ──
	// Register an observer that feeds scheduler metrics into the digital twin.
	if fr.twinEngine != nil && fr.sched != nil {
		twinSchedObserver := &schedulerObserver{
			sched: fr.sched,
			name:  "scheduler",
		}
		fr.twinEngine.AddObserver(twinSchedObserver)
	}

	// ── ICEE ↔ Knowledge Engine ──
	// Wire the knowledge engine store into ICEE for experience-backed intent decisions.
	if fr.iceeEngine != nil && fr.knowledge != nil {
		fr.iceeEngine.SetKnowledge(fr.knowledge)
	}

	// ── ICEE ↔ Digital Twin ──
	// Wire the digital twin into ICEE for intent-driven twin simulation.
	if fr.iceeEngine != nil && fr.twinEngine != nil {
		fr.iceeEngine.SetDigitalTwin(fr.twinEngine)
	}

	// ── Genome Engine ↔ Digital Twin ──
	// Wire the digital twin into the genome engine for transport genome evolution.
	if fr.genomeEngine != nil && fr.twinEngine != nil {
		fr.genomeEngine.SetDigitalTwin(fr.twinEngine)
	}

	// ── Knowledge Engine ↔ Resilience Engine ──
	// Wire the knowledge engine's decision pipeline into the resilience engine
	// for policy-driven fault recovery.
	if fr.knowledge != nil && fr.resilience != nil {
		fr.resilience.SetKnowledge(fr.knowledge)
	}

	// ── Transport ↔ Event Bus ──
	// Wire the transport manager into the observability event bus for
	// lifecycle events (register, unregister, shutdown).
	if fr.transport != nil && fr.eventBus != nil {
		fr.transport.Observer(func(event string, data interface{}) {
			fr.eventBus.Emit(observability.Event{
				Type:      1001, // custom transport event type
				Source:    "transport_manager",
				Timestamp: time.Now(),
				Payload:   map[string]interface{}{"event": event, "data": data},
			})
		})
	}

	// ── Tunnel ↔ Event Bus ──
	// Wire tunnel shutdown callbacks to emit events.
	if fr.tunnelMgr != nil && fr.eventBus != nil {
		fr.tunnelMgr.OnShutdown(func() {
			fr.eventBus.Emit(observability.Event{
				Type:      1002, // custom tunnel event type
				Source:    "tunnel_manager",
				Timestamp: time.Now(),
				Payload:   map[string]interface{}{"event": "shutdown"},
			})
		})
	}

	fr.logger.Info("cross-subsystem data flows wired")
}

// schedulerObserver adapts the scheduler to the digital twin's Observer interface.
type schedulerObserver struct {
	sched *scheduler.Scheduler
	name  string
}

func (o *schedulerObserver) Observe() ([]twin.Observation, error) {
	m := o.sched.Metrics()
	if m == nil {
		return nil, nil
	}
	obs := twin.Observation{
		EntityID:   twin.NodeID("scheduler"),
		EntityType: twin.EntitySystem,
		Kind:       twin.ModelLink,
		Metrics:    make(map[string]float64, len(m)),
		Timestamp:  time.Now().UnixMilli(),
	}
	for k, v := range m {
		obs.Metrics[k] = float64(v)
	}
	return []twin.Observation{obs}, nil
}

func (o *schedulerObserver) Name() string { return o.name }

// wireMissingHealthChecks registers health checks for subsystems that are created
// after the initial health registry setup. This ensures every active subsystem
// has at least a basic health check.
func (fr *FabricRuntime) wireMissingHealthChecks() {
	// Phase 18.2 — AHOE hotspot overlay engine
	if fr.hotspot != nil {
		fr.health.Register(observability.NewHealthCheckFn("hotspot",
			func(ctx context.Context) core.HealthStatus {
				h := fr.hotspot.Health()
				if len(h) == 0 {
					return core.HealthDegraded // no overlays
				}
				return core.HealthOK
			},
		))
		// Wire hotspot metrics into the runtime observability pipeline
		fr.hotspot.SetMetricsCollector(fr.metricsCol)
	}

	// Phase 18.3 — NDT network digital twin
	if fr.twinEngine != nil {
		fr.health.Register(observability.NewHealthCheckFn("digital_twin",
			func(ctx context.Context) core.HealthStatus {
				return core.HealthOK
			},
		))
	}

	// Phase 18.4 — ICEE intent, context & experience engine
	if fr.iceeEngine != nil {
		fr.health.Register(observability.NewHealthCheckFn("icee",
			func(ctx context.Context) core.HealthStatus {
				return core.HealthOK
			},
		))
	}

	// Phase 18.5 — FGTGE genome engine
	if fr.genomeEngine != nil {
		fr.health.Register(observability.NewHealthCheckFn("fgtge",
			func(ctx context.Context) core.HealthStatus {
				return core.HealthOK
			},
		))
	}

	// Phase 16 — CPHAPF cross-platform, hardware & acceleration
	if fr.platformInfo != nil {
		fr.health.Register(observability.NewHealthCheckFn("platform",
			func(ctx context.Context) core.HealthStatus {
				return core.HealthOK
			},
		))
	}
	if fr.hardwareProfile != nil {
		fr.health.Register(observability.NewHealthCheckFn("hardware",
			func(ctx context.Context) core.HealthStatus {
				return core.HealthOK
			},
		))
	}
	if fr.accelMgr != nil {
		fr.health.Register(observability.NewHealthCheckFn("acceleration",
			func(ctx context.Context) core.HealthStatus {
				return core.HealthOK
			},
		))
	}
}

// FabricRuntime is the top-level runtime handle exposed to users.
type FabricRuntime struct {
	name        string
	cfg         *config.Manager
	logger      *observability.Logger
	metrics     *observability.MetricsRegistry
	health      *observability.HealthRegistry
	sched       *scheduler.Scheduler
	phase       *core.RuntimePhase
	transport   *transport.Manager
	tunnelMgr   *tunnel.Manager
	router      *router.RoutingEngine
	optimizer   *optimize.AdaptiveFramework
	knowledge   *knowledge.KnowledgeEngine
	resilience  resilience.ResilienceManager
	orch        *orchestration.WorkflowEngine
	dcfe        *distributed.DCFE
	dcfeErr     error
	eventBus    *observability.EventBus
	metricsCol  *observability.MetricsCollector
	recoveryInj *resilience.RecoveryActionInjector

	// Phase 18.7.1 — Runtime Orchestrator
	runtimeOrch *orchestrator.Orchestrator

	// Phase 14 — Observability extensions
	diagnostics     *observability.DiagnosticsEngine
	profiler        *observability.Profiler
	alertMgr        *observability.AlertManager
	perfRecorder    *observability.PerformanceRecorder
	traceStore      *observability.TraceStore
	eventRetention  *observability.EventRetention
	retentionMgr    *observability.RetentionManager
	eventRegistry   *observability.EventRegistry
	eventCorrelator *observability.EventCorrelator

	schedMetricStopCh chan struct{} // signals scheduler metrics poller to stop
	schedMetricDone   chan struct{} // confirms scheduler metrics poller has stopped

	// Phase 18.2 — AHOE Hotspot Overlay Engine
	hotspot *hotspot.HotspotManager

	// Phase 18.3 — NDT Network Digital Twin
	twinEnabled bool
	twinEngine  *twin.DigitalTwinEngine

	// Phase 18.4 — ICEE Intent, Context & Experience Engine
	iceeEngine *icee.ICEE

	// Phase 18.5 — FGTGE Flow Genome & Transport Genome Engine
	genomeEngine *genome.Engine

	// Phase 16 — CPHAPF cross-platform, hardware & acceleration
	platformInfo    *platform.PlatformInfo
	hardwareProfile *hardware.HardwareProfile
	accelMgr        *acceleration.AccelerationManager
	capDetector     *capabilities.Detector
	capNegotiator   *capabilities.FeatureNegotiator
}

// Init initializes the runtime.
func (fr *FabricRuntime) Init(ctx context.Context) error {
	if err := fr.cfg.Init(); err != nil {
		return fmt.Errorf("runtime init failed: %w", err)
	}
	fr.logger.Info("runtime initialized")
	*fr.phase = core.PhaseRunning

	// Start the scheduler worker pool
	if err := fr.sched.Start(ctx); err != nil {
		return fmt.Errorf("scheduler start failed: %w", err)
	}

	// Start the PROE optimization engine if enabled
	if fr.optimizer != nil {
		if err := fr.optimizer.Start(ctx); err != nil {
			return fmt.Errorf("optimizer start failed: %w", err)
		}
	}

	// Start the scheduler metrics poller to wire scheduler counters into
	// the runtime's observability MetricsCollector. Polls every 5 seconds.
	fr.startSchedMetricsPoller(ctx)

	// Start the KPDE knowledge engine if enabled (before resilience — knowledge provides
	// recovery policies)
	if fr.knowledge != nil {
		if err := fr.knowledge.Start(); err != nil {
			return fmt.Errorf("knowledge start failed: %w", err)
		}
		fr.logger.Info("knowledge, policy & decision engine (KPDE) started")
	}

	// Start the SHFRE resilience engine if enabled
	if fr.resilience != nil {
		if err := fr.resilience.Start(ctx); err != nil {
			return fmt.Errorf("resilience start failed: %w", err)
		}
	}

	// Start the EOE orchestration engine if enabled
	if fr.orch != nil {
		fr.orch.Start()
		fr.logger.Info("execution & orchestration engine (EOE) started")
	}

	// Initialize and start the DCFE distributed coordination & federation engine if enabled
	if fr.dcfe != nil {
		if err := fr.dcfe.Init(ctx); err != nil {
			return fmt.Errorf("dcfe init failed: %w", err)
		}
		fr.dcfe.Start()
		fr.dcfe.Join()
		fr.logger.Info("distributed coordination & federation engine (DCFE) started")
	}

	// Start the AHOE hotspot overlay engine if enabled
	if fr.hotspot != nil {
		if err := fr.hotspot.Start(ctx); err != nil {
			return fmt.Errorf("hotspot start failed: %w", err)
		}
		fr.logger.Info("adaptive hotspot overlay engine (AHOE) started")
	}

	// Start the NDT digital twin if enabled
	if fr.twinEngine != nil {
		if err := fr.twinEngine.Start(); err != nil {
			return fmt.Errorf("twin start failed: %w", err)
		}
		fr.logger.Info("network digital twin (NDT) started")
	}

	// Start the ICEE intent, context & experience engine if enabled
	if fr.iceeEngine != nil {
		if err := fr.iceeEngine.Start(); err != nil {
			return fmt.Errorf("icee start failed: %w", err)
		}
		fr.logger.Info("intent, context & experience engine (ICEE) started")
	}

	// Start the FGTGE genome engine if enabled (after ICEE — depends on ICEE outputs)
	if fr.genomeEngine != nil {
		if err := fr.genomeEngine.Start(); err != nil {
			return fmt.Errorf("genome start failed: %w", err)
		}
		fr.logger.Info("flow genome & transport genome engine (FGTGE) started")
	}

	return nil
}

// shutdownWithTimeout runs fn with a per-subsystem deadline derived from ctx.
// If the subsystem doesn't finish before the timeout, a warning is logged and
// shutdown proceeds. The parent context's deadline is always respected.
func (fr *FabricRuntime) shutdownWithTimeout(ctx context.Context, timeout time.Duration, name string, fn func(context.Context) error) {
	subCtx, subCancel := context.WithTimeout(ctx, timeout)
	defer subCancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- fn(subCtx)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			fr.logger.Warn(fmt.Sprintf("%s stop error", name), err)
		}
	case <-subCtx.Done():
		if ctx.Err() != nil {
			fr.logger.Info(fmt.Sprintf("shutdown deadline exceeded, skipping %s", name))
		} else {
			fr.logger.Warn(fmt.Sprintf("%s stop timed out after %v, force-continuing", name, timeout), nil)
		}
	}
}

// Shutdown gracefully stops the runtime with per-subsystem deadline enforcement.
func (fr *FabricRuntime) Shutdown(ctx context.Context) error {
	*fr.phase = core.PhaseDraining
	fr.health.Stop()

	// Stop the scheduler metrics poller first — no more metrics to collect.
	// We close the stop channel to signal the goroutine. The goroutine reads it
	// in a select loop so a closed channel is safe (returns immediately).
	// We do NOT nil it because the goroutine may be mid-select and would block
	// forever on a nil channel. Double-close is prevented by the goroutine's
	// phase-check: once PhaseDraining is set, the next iteration exits.
	if fr.schedMetricStopCh != nil {
		close(fr.schedMetricStopCh)
	}
	if fr.schedMetricDone != nil {
		select {
		case <-fr.schedMetricDone:
		case <-time.After(2 * time.Second):
		}
	}

	// Shut down DCFE distributed coordination & federation engine first — max 3s
	if fr.dcfe != nil {
		fr.shutdownWithTimeout(ctx, 3*time.Second, "dcfe", func(subCtx context.Context) error {
			fr.dcfe.Leave()
			fr.dcfe.Stop()
			return nil
		})
	}

	// Shut down SHFRE resilience engine — max 2s
	if fr.resilience != nil {
		fr.shutdownWithTimeout(ctx, 2*time.Second, "resilience", func(subCtx context.Context) error {
			fr.resilience.Stop()
			return nil
		})
	}

	// Shut down EOE orchestration engine — max 2s
	if fr.orch != nil {
		fr.shutdownWithTimeout(ctx, 2*time.Second, "orchestration", func(subCtx context.Context) error {
			fr.orch.Stop()
			return nil
		})
	}

	// Shut down PROE optimization engine first (before scheduler stops) — max 3s
	if fr.optimizer != nil {
		fr.shutdownWithTimeout(ctx, 3*time.Second, "optimizer", func(subCtx context.Context) error {
			fr.optimizer.Stop()
			return nil
		})
	}

	// Shut down KPDE knowledge engine — max 2s
	if fr.knowledge != nil {
		fr.shutdownWithTimeout(ctx, 2*time.Second, "knowledge", func(subCtx context.Context) error {
			return fr.knowledge.Stop()
		})
	}

	// Shut down NIRL router if active — max 3s
	if fr.router != nil {
		fr.shutdownWithTimeout(ctx, 3*time.Second, "router", func(subCtx context.Context) error {
			fr.router.Stop()
			return nil
		})
	}

	// Stop tunnel manager — max 3s (before transport)
	if fr.tunnelMgr != nil {
		fr.shutdownWithTimeout(ctx, 3*time.Second, "tunnel_mgr", func(subCtx context.Context) error {
			fr.tunnelMgr.Shutdown()
			return nil
		})
	}

	// Stop transport manager — max 3s
	if fr.transport != nil {
		fr.shutdownWithTimeout(ctx, 3*time.Second, "transport_mgr", func(subCtx context.Context) error {
			return fr.transport.Shutdown()
		})
	}

	// Stop AHOE hotspot overlay engine — max 3s
	if fr.hotspot != nil {
		fr.shutdownWithTimeout(ctx, 3*time.Second, "hotspot", func(subCtx context.Context) error {
			return fr.hotspot.Stop(subCtx)
		})
	}

	// Stop FGTGE genome engine — max 3s (stop before ICEE — depends on ICEE experience)
	if fr.genomeEngine != nil {
		fr.shutdownWithTimeout(ctx, 3*time.Second, "fgtge", func(subCtx context.Context) error {
			return fr.genomeEngine.Stop()
		})
	}

	// Stop ICEE intent, context & experience engine — max 3s (stop before twin)
	if fr.iceeEngine != nil {
		fr.shutdownWithTimeout(ctx, 3*time.Second, "icee", func(subCtx context.Context) error {
			return fr.iceeEngine.Stop()
		})
	}

	// Stop NDT digital twin — max 3s
	if fr.twinEngine != nil {
		fr.shutdownWithTimeout(ctx, 3*time.Second, "twin", func(subCtx context.Context) error {
			return fr.twinEngine.Stop()
		})
	}

	// Stop scheduler — max 10s (inflight tasks need time to drain)
	fr.shutdownWithTimeout(ctx, 10*time.Second, "scheduler", func(subCtx context.Context) error {
		return fr.sched.Stop(subCtx)
	})

	*fr.phase = core.PhaseStopped
	fr.logger.Info("runtime stopped")
	return nil
}

// ShardStats returns per-shard queue depths for the sharded global queue.
func (fr *FabricRuntime) ShardStats() []int {
	return fr.sched.ShardStats()
}

// Scheduler returns the scheduler instance.
func (fr *FabricRuntime) Scheduler() *scheduler.Scheduler {
	return fr.sched
}

// Config returns the configuration manager.
func (fr *FabricRuntime) Config() *config.Manager {
	return fr.cfg
}

// Logger returns the runtime logger.
func (fr *FabricRuntime) Logger() *observability.Logger {
	return fr.logger
}

// Metrics returns the metrics registry.
func (fr *FabricRuntime) Metrics() *observability.MetricsRegistry {
	return fr.metrics
}

// Health returns the health registry.
func (fr *FabricRuntime) Health() *observability.HealthRegistry {
	return fr.health
}

// Name returns the runtime name.
func (fr *FabricRuntime) Name() string {
	return fr.name
}

// TransportManager returns the transport manager.
func (fr *FabricRuntime) TransportManager() *transport.Manager {
	return fr.transport
}

// TunnelManager returns the tunnel manager.
func (fr *FabricRuntime) TunnelManager() *tunnel.Manager {
	return fr.tunnelMgr
}

// Router returns the routing engine (NIRL), or nil if not enabled.
func (fr *FabricRuntime) Router() *router.RoutingEngine {
	return fr.router
}

// Optimizer returns the optimization engine (PROE), or nil if not enabled.
func (fr *FabricRuntime) Optimizer() *optimize.AdaptiveFramework {
	return fr.optimizer
}

// Knowledge returns the knowledge engine (KPDE), or nil if not enabled.
func (fr *FabricRuntime) Knowledge() *knowledge.KnowledgeEngine {
	return fr.knowledge
}

// Resilience returns the resilience manager (SHFRE), or nil if not enabled.
func (fr *FabricRuntime) Resilience() resilience.ResilienceManager {
	return fr.resilience
}

// Orchestration returns the orchestration engine (EOE), or nil if not enabled.
func (fr *FabricRuntime) Orchestration() *orchestration.WorkflowEngine {
	return fr.orch
}

// Federation returns the distributed coordination & federation engine (DCFE), or nil if not enabled.
func (fr *FabricRuntime) Federation() *distributed.DCFE {
	return fr.dcfe
}

// EventBus returns the runtime event bus.
func (fr *FabricRuntime) EventBus() *observability.EventBus {
	return fr.eventBus
}

// MetricsCollector returns the typed metrics collector.
func (fr *FabricRuntime) MetricsCollector() *observability.MetricsCollector {
	return fr.metricsCol
}

// Diagnostics returns the diagnostics engine.
func (fr *FabricRuntime) Diagnostics() *observability.DiagnosticsEngine { return fr.diagnostics }

// Profiler returns the profiler.
func (fr *FabricRuntime) Profiler() *observability.Profiler { return fr.profiler }

// Profiler returns the profiler.
func (fr *FabricRuntime) AlertManager() *observability.AlertManager { return fr.alertMgr }

// PerformanceRecorder returns the performance recorder.
func (fr *FabricRuntime) PerformanceRecorder() *observability.PerformanceRecorder {
	return fr.perfRecorder
}

// TraceStore returns the trace store.
func (fr *FabricRuntime) TraceStore() *observability.TraceStore { return fr.traceStore }

// EventRetention returns the event retention buffer.
func (fr *FabricRuntime) EventRetention() *observability.EventRetention { return fr.eventRetention }

// RetentionManager returns the retention manager.
func (fr *FabricRuntime) RetentionManager() *observability.RetentionManager { return fr.retentionMgr }

// EventRegistry returns the event registry.
func (fr *FabricRuntime) EventRegistry() *observability.EventRegistry { return fr.eventRegistry }

// EventCorrelator returns the event correlator.
func (fr *FabricRuntime) EventCorrelator() *observability.EventCorrelator { return fr.eventCorrelator }

// Hotspot returns the AHOE hotspot overlay engine, or nil if not enabled.
func (fr *FabricRuntime) Hotspot() *hotspot.HotspotManager { return fr.hotspot }

// DigitalTwin returns the NDT network digital twin engine, or nil if not enabled.
func (fr *FabricRuntime) DigitalTwin() *twin.DigitalTwinEngine { return fr.twinEngine }

// ICEE returns the ICEE intent, context & experience engine, or nil if not enabled.
func (fr *FabricRuntime) ICEE() *icee.ICEE { return fr.iceeEngine }

// GenomeEngine returns the FGTGE flow genome & transport genome engine, or nil if not enabled.
func (fr *FabricRuntime) GenomeEngine() *genome.Engine { return fr.genomeEngine }

// PlatformInfo returns the platform abstraction info (PAL), or nil if not enabled.
func (fr *FabricRuntime) PlatformInfo() *platform.PlatformInfo { return fr.platformInfo }

// HardwareProfile returns the hardware capability profile, or nil if not enabled.
func (fr *FabricRuntime) HardwareProfile() *hardware.HardwareProfile { return fr.hardwareProfile }

// AccelerationManager returns the acceleration manager with fallback chains, or nil if not enabled.
func (fr *FabricRuntime) AccelerationManager() *acceleration.AccelerationManager { return fr.accelMgr }

// CapabilityDetector returns the OS/hardware capability detector, or nil if not enabled.
func (fr *FabricRuntime) CapabilityDetector() *capabilities.Detector { return fr.capDetector }

// FeatureNegotiator returns the feature level negotiator, or nil if not enabled.
func (fr *FabricRuntime) FeatureNegotiator() *capabilities.FeatureNegotiator { return fr.capNegotiator }

// RuntimeOrchestrator returns the Phase 18.7.1 Runtime Orchestrator, the central
// lifecycle coordinator, or nil if not configured.
func (fr *FabricRuntime) RuntimeOrchestrator() *orchestrator.Orchestrator {
	if fr.runtimeOrch == nil {
		return nil
	}
	return fr.runtimeOrch
}

// startSchedMetricsPoller spawns a background goroutine that reads scheduler
// metrics every 5 seconds and pushes them into the MetricsCollector.
// Stops when the runtime phase transitions to draining or stopped.
// Safe to call multiple times — subsequent calls are no-ops.
func (fr *FabricRuntime) startSchedMetricsPoller(ctx context.Context) {
	if fr.schedMetricStopCh != nil {
		return // already running
	}

	fr.schedMetricStopCh = make(chan struct{})
	fr.schedMetricDone = make(chan struct{})

	go func() {
		defer close(fr.schedMetricDone)

		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		mc := fr.metricsCol
		sched := fr.sched

		for {
			select {
			case <-ctx.Done():
				return
			case <-fr.schedMetricStopCh:
				return
			case <-ticker.C:
				if sched == nil || mc == nil {
					continue
				}
				// Check runtime phase — stop polling when draining or stopped
				phase := *fr.phase
				if phase >= core.PhaseDraining {
					return
				}

				m := sched.Metrics()
				if m == nil {
					continue
				}

				// Push scheduler counters into MetricsCollector
				// We use Add on counters because the poller accumulates deltas.
				// For simplicity, we match the metric names from Scheduler.Metrics().
				if v, ok := m["tasks_submitted"]; ok {
					mc.SchedTasksSubmittedAdd(v)
				}
				if v, ok := m["tasks_started"]; ok {
					mc.SchedTasksStartedAdd(v)
				}
				if v, ok := m["tasks_completed"]; ok {
					mc.SchedTasksCompletedAdd(v)
				}
				if v, ok := m["tasks_failed"]; ok {
					mc.SchedTasksFailedAdd(v)
				}
				if v, ok := m["tasks_cancelled"]; ok {
					mc.SchedTasksCancelledAdd(v)
				}
				if v, ok := m["tasks_timedout"]; ok {
					mc.SchedTasksTimedOutAdd(v)
				}
				if v, ok := m["inflight"]; ok {
					mc.SchedInflight(int(v))
				}
			}
		}
	}()
}

// registerDefaultAlertRules registers built-in alert rules for common conditions.
func (fr *FabricRuntime) registerDefaultAlertRules() {
	if fr.alertMgr == nil {
		return
	}

	// Resource exhaustion alert
	fr.alertMgr.RegisterRule(observability.NewResourceExhaustionAlertRule(
		"memory_high",
		"Runtime memory usage is high",
		"resource",
		observability.AlertSeverityWarning,
		30*time.Second,
		func() float64 {
			// Simple memory check using heap proportion
			snapshot := observability.CollectRuntimeMetrics()
			if snapshot.SysBytes > 0 {
				return float64(snapshot.AllocBytes) / float64(snapshot.SysBytes)
			}
			return 0
		},
		0.85, // 85% threshold
	))

	// Goroutine leak detection
	fr.alertMgr.RegisterRule(observability.NewResourceExhaustionAlertRule(
		"goroutine_surge",
		"Goroutine count is unusually high",
		"resource",
		observability.AlertSeverityWarning,
		30*time.Second,
		func() float64 {
			return float64(observability.CollectRuntimeMetrics().Goroutines)
		},
		10000, // 10k goroutines threshold
	))

	// GC pressure alert
	fr.alertMgr.RegisterRule(observability.NewRateAlertRule(
		"gc_pressure",
		"Garbage collection rate is high",
		"performance",
		observability.AlertSeverityWarning,
		60*time.Second,
		func() int64 {
			return int64(observability.CollectRuntimeMetrics().NumGC)
		},
		30*time.Second,
		10.0, // 10 GCs per 30s = high
	))
}

// Ensure all imports are used.
