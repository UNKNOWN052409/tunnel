package orchestrator

import (
	"context"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/genome"
	"github.com/fabric/fabric-runtime/pkg/runtime/hotspot"
	"github.com/fabric/fabric-runtime/pkg/runtime/icee"
	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
	"github.com/fabric/fabric-runtime/pkg/runtime/optimize"
	"github.com/fabric/fabric-runtime/pkg/runtime/resilience"
	"github.com/fabric/fabric-runtime/pkg/runtime/router"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
	"github.com/fabric/fabric-runtime/pkg/runtime/twin"
)

// —————————————————————————————————————————————
// Component adapters — wrap existing subsystems
// into the unified Component contract.
// —————————————————————————————————————————————

// SchedulerAdapter wraps *scheduler.Scheduler as a Component.
func SchedulerAdapter(s *scheduler.Scheduler, deps ...ComponentID) Component {
	return NewFuncComponent(
		"scheduler",
		WithVersion("0.1.0"),
		WithCapabilities("scheduling"),
		WithDependencies(deps...),
		WithPriority(10),
		WithStart(func(ctx context.Context) error { return s.Start(ctx) }),
		WithStop(func(ctx context.Context) error { return s.Stop(ctx) }),
		WithHealth(func(ctx context.Context) core.HealthStatus { return s.Health(ctx) }),
	)
}

// KnowledgeAdapter wraps *knowledge.KnowledgeEngine as a Component.
func KnowledgeAdapter(k *knowledge.KnowledgeEngine, deps ...ComponentID) Component {
	return NewFuncComponent(
		"knowledge",
		WithVersion("0.1.0"),
		WithCapabilities("knowledge", "policy", "decision"),
		WithDependencies(deps...),
		WithPriority(30),
		WithStart(func(ctx context.Context) error { return k.Start() }),
		WithStop(func(ctx context.Context) error { return k.Stop() }),
	)
}

// TwinAdapter wraps *twin.DigitalTwinEngine as a Component.
func TwinAdapter(t *twin.DigitalTwinEngine, deps ...ComponentID) Component {
	return NewFuncComponent(
		"twin",
		WithVersion("0.1.0"),
		WithCapabilities("digital_twin"),
		WithDependencies(deps...),
		WithPriority(80),
		WithStart(func(ctx context.Context) error { return t.Start() }),
		WithStop(func(ctx context.Context) error { return t.Stop() }),
		WithInit(func(ctx context.Context) error { return t.Init() }),
	)
}

// TransportManagerAdapter wraps *transport.Manager as a Component.
func TransportManagerAdapter(tm *transport.Manager, deps ...ComponentID) Component {
	return NewFuncComponent(
		"transport_manager",
		WithVersion("0.1.0"),
		WithCapabilities("transport"),
		WithDependencies(deps...),
		WithPriority(100),
		WithStop(func(ctx context.Context) error { return tm.Shutdown() }),
	)
}

// TunnelManagerAdapter wraps *tunnel.Manager as a Component.
func TunnelManagerAdapter(tm *tunnel.Manager, deps ...ComponentID) Component {
	return NewFuncComponent(
		"tunnel_manager",
		WithVersion("0.1.0"),
		WithCapabilities("tunnel"),
		WithDependencies(deps...),
		WithPriority(90),
		WithStop(func(ctx context.Context) error { tm.Shutdown(); return nil }),
	)
}

// RouterAdapter wraps *router.RoutingEngine as a Component.
func RouterAdapter(r *router.RoutingEngine, deps ...ComponentID) Component {
	return NewFuncComponent(
		"router",
		WithVersion("0.1.0"),
		WithCapabilities("routing"),
		WithDependencies(deps...),
		WithPriority(70),
		WithStop(func(ctx context.Context) error { r.Stop(); return nil }),
	)
}

// OptimizerAdapter wraps *optimize.AdaptiveFramework as a Component.
func OptimizerAdapter(opt *optimize.AdaptiveFramework, deps ...ComponentID) Component {
	return NewFuncComponent(
		"optimizer",
		WithVersion("0.1.0"),
		WithCapabilities("optimization"),
		WithDependencies(deps...),
		WithPriority(25),
		WithStart(func(ctx context.Context) error { return opt.Start(ctx) }),
		WithStop(func(ctx context.Context) error { opt.Stop(); return nil }),
	)
}

// ResilienceAdapter wraps resilience.ResilienceManager as a Component.
func ResilienceAdapter(r resilience.ResilienceManager, deps ...ComponentID) Component {
	return NewFuncComponent(
		"resilience",
		WithVersion("0.1.0"),
		WithCapabilities("resilience", "recovery"),
		WithDependencies(deps...),
		WithPriority(40),
		WithStart(func(ctx context.Context) error { return r.Start(ctx) }),
		WithStop(func(ctx context.Context) error { r.Stop(); return nil }),
	)
}

// HotspotAdapter wraps *hotspot.HotspotManager as a Component.
func HotspotAdapter(h *hotspot.HotspotManager, deps ...ComponentID) Component {
	return NewFuncComponent(
		"hotspot",
		WithVersion("0.1.0"),
		WithCapabilities("hotspot", "overlay"),
		WithDependencies(deps...),
		WithPriority(75),
		WithStart(func(ctx context.Context) error { return h.Start(ctx) }),
		WithStop(func(ctx context.Context) error { return h.Stop(ctx) }),
	)
}

// ICEEAdapter wraps *icee.ICEE as a Component.
func ICEEAdapter(ice *icee.ICEE, deps ...ComponentID) Component {
	return NewFuncComponent(
		"icee",
		WithVersion("0.1.0"),
		WithCapabilities("intent", "context", "experience"),
		WithDependencies(deps...),
		WithPriority(85),
		WithStart(func(ctx context.Context) error { return ice.Start() }),
		WithStop(func(ctx context.Context) error { return ice.Stop() }),
	)
}

// GenomeAdapter wraps *genome.Engine as a Component.
func GenomeAdapter(g *genome.Engine, deps ...ComponentID) Component {
	return NewFuncComponent(
		"genome",
		WithVersion("0.1.0"),
		WithCapabilities("genome", "evolution"),
		WithDependencies(deps...),
		WithPriority(95),
		WithStart(func(ctx context.Context) error { return g.Start() }),
		WithStop(func(ctx context.Context) error { return g.Stop() }),
	)
}

// —————————————————————————————————————————————
// No-op adapters for subsystems that don't exist yet
// but are expected by the 18.7.x roadmap.
// —————————————————————————————————————————————

// NoopComponent is a Component that does nothing.
type NoopComponent struct {
	id   ComponentID
	deps []ComponentID
	caps []string
	prio int
}

// NewNoopComponent creates a component that registers but does nothing.
func NewNoopComponent(id ComponentID, caps []string, deps ...ComponentID) *NoopComponent {
	return &NoopComponent{id: id, deps: deps, caps: caps, prio: 200}
}

func (n *NoopComponent) ID() ComponentID                                            { return n.id }
func (n *NoopComponent) Version() string                                            { return "0.1.0" }
func (n *NoopComponent) Capabilities() []string                                     { return n.caps }
func (n *NoopComponent) Dependencies() []ComponentID                                { return append([]ComponentID(nil), n.deps...) }
func (n *NoopComponent) Priority() int                                              { return n.prio }
func (n *NoopComponent) Init(ctx context.Context) error                             { return nil }
func (n *NoopComponent) Start(ctx context.Context) error                            { return nil }
func (n *NoopComponent) Stop(ctx context.Context) error                             { return nil }
func (n *NoopComponent) Health(ctx context.Context) core.HealthStatus               { return core.HealthOK }
func (n *NoopComponent) Metrics(ctx context.Context) map[string]float64             { return nil }
func (n *NoopComponent) Configure(ctx context.Context, cfg map[string]string) error { return nil }
