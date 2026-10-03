package distributed

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// DCFEState represents the lifecycle state of the DCFE engine.
type DCFEState int32

const (
	DCFECreated DCFEState = iota
	DCFEInitializing
	DCFERunning
	DCFEDraining
	DCFEStopped
	DCFEFailed
)

func (s DCFEState) String() string {
	switch s {
	case DCFECreated:
		return "CREATED"
	case DCFEInitializing:
		return "INITIALIZING"
	case DCFERunning:
		return "RUNNING"
	case DCFEDraining:
		return "DRAINING"
	case DCFEStopped:
		return "STOPPED"
	case DCFEFailed:
		return "FAILED"
	default:
		return "UNKNOWN"
	}
}

// DCFE is the top-level Distributed Coordination & Federation Engine.
// It integrates all subsystems: node registry, membership, capabilities,
// metadata, federation, synchronization, security, leader election, and health.
type DCFE struct {
	cfg   Config
	state atomic.Int32

	// Core components
	registry      *NodeRegistry
	lifecycle     *NodeLifecycle
	membership    *MembershipManager
	caps          *CapabilityDiscovery
	metadata      *MetadataStore
	cluster       *ClusterState
	trust         *TrustStore
	federation    *FederationManager
	sync          *SyncEngine
	security      *NodeAuthenticator
	fedGuard      *FederationGuard
	health        *DistributedHealth
	observability *DCFEObservability
	leader        *LeaderElection
	sessions      *SessionManager

	// Transport (in-process by default, can be TCP)
	transport SyncTransport

	// Lifecycle
	mu     sync.Mutex
	stopCh chan struct{}
	wg     sync.WaitGroup
}

// NewDCFE creates a new DCFE instance with the given config and transport.
func NewDCFE(cfg Config, transport SyncTransport) (*DCFE, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid DCFE config: %w", err)
	}

	// Generate node ID if not set
	selfID := NodeID(cfg.NodeID)
	if selfID == "" {
		selfID = GenerateNodeID(cfg.NodeName)
		cfg.NodeID = string(selfID)
	}

	// Set advertise address
	if cfg.AdvertiseAddr == "" {
		cfg.AdvertiseAddr = cfg.ListenAddr
	}

	// Create core components
	registry := NewNodeRegistry(cfg, selfID)
	lifecycle := NewNodeLifecycle(registry, cfg, selfID)
	metadata := NewMetadataStore()
	cluster := NewClusterState(cfg.ClusterName)
	trust := NewTrustStore()

	// Create session manager (auto-rotating keys)
	sessions := NewSessionManager(selfID, cfg.NodeName)

	// Create capability discovery with default capabilities
	caps := NewCapabilityDiscovery(registry)
	caps.Advertise(Capability{Name: CapFeatureFederation, Version: "1.0.0"})
	caps.Advertise(Capability{Name: CapFeatureObservability, Version: "1.0.0"})

	// Create security components
	auth := NewNodeAuthenticator(trust)
	signer := NewMetadataSigner([]byte(cfg.TrustToken))
	fedGuard := NewFederationGuard(trust, signer, cfg)

	// Create membership
	membership := NewMembershipManager(registry, cfg)

	// Create federation
	federation := NewFederationManager(registry, trust, cfg)

	// Set up sync transport
	if transport == nil {
		transport = NewInProcessSyncTransport()
	}

	// Determine effective transport (optionally wrapped with session auth)
	effectiveTransport := transport
	if transport != nil && sessions != nil {
		effectiveTransport = NewAuthenticatedTransport(transport, sessions, selfID)
	}

	// Wire transport into federation manager, leader election, and lifecycle
	federation.SetTransport(effectiveTransport)

	// Create sync engine
	syncEngine := NewSyncEngine(registry, metadata, cluster, transport, cfg)

	// Register self in the sync transport
	if ist, ok := transport.(*InProcessSyncTransport); ok {
		ist.Register(selfID, syncEngine)
	}

	// Create leader election
	leader := NewLeaderElection(selfID, registry, membership, syncEngine, 0)
	leader.SetTransport(effectiveTransport)

	// Wire transport into lifecycle
	lifecycle.SetTransport(effectiveTransport)

	// Create health
	distHealth := NewDistributedHealth(registry, cluster)

	// Create observability
	obs := NewDCFEObservability(registry, federation, cluster, syncEngine, distHealth, caps)

	dcfe := &DCFE{
		cfg:           cfg,
		registry:      registry,
		lifecycle:     lifecycle,
		membership:    membership,
		caps:          caps,
		metadata:      metadata,
		cluster:       cluster,
		trust:         trust,
		federation:    federation,
		sync:          syncEngine,
		security:      auth,
		fedGuard:      fedGuard,
		health:        distHealth,
		observability: obs,
		leader:        leader,
		sessions:      sessions,
		transport:     transport,
		stopCh:        make(chan struct{}),
	}

	return dcfe, nil
}

// Init initializes the DCFE engine.
func (d *DCFE) Init(ctx context.Context) error {
	if !d.state.CompareAndSwap(int32(DCFECreated), int32(DCFEInitializing)) {
		return NewError(ErrDCFEAlreadyInit, fmt.Sprintf("dcfe in state %s", DCFEState(d.state.Load())))
	}

	// Register self
	selfNode := NewNodeInfo(
		NodeID(d.cfg.NodeID),
		d.cfg.NodeName,
		d.cfg.AdvertiseAddr,
		d.caps.LocalCapabilities(),
		NodeMetadata{
			Version:   "1.0.0",
			BuildInfo: "dcfe-1.0.0",
		},
	)
	selfNode.Version = "1.0.0"
	selfNode.ProtocolVer = "1.0.0"

	if err := d.registry.Register(selfNode); err != nil {
		d.state.Store(int32(DCFEFailed))
		return fmt.Errorf("failed to register self: %w", err)
	}

	// Set self to active
	_ = d.registry.UpdateState(NodeID(d.cfg.NodeID), NodeActive, "self initialized")

	d.state.Store(int32(DCFERunning))
	return nil
}

// Start begins all DCFE subsystems.
func (d *DCFE) Start() {
	d.membership.Start()
	d.leader.Start()
	d.sync.Start()

	d.wg.Add(1)
	go d.healthCheckLoop()
}

// Stop gracefully shuts down the DCFE engine.
func (d *DCFE) Stop() {
	d.state.Store(int32(DCFEDraining))

	// Graceful leave from cluster
	_ = d.lifecycle.Leave()

	d.leader.Stop()
	d.sync.Stop()
	d.membership.Stop()
	d.sessions.Stop()

	// Close TCP transport if it's a TCPTransport
	if tcpTransport, ok := d.transport.(*TCPTransport); ok {
		tcpTransport.Stop()
	}

	d.state.Store(int32(DCFEStopped))
	close(d.stopCh)
	d.wg.Wait()
}

// Join initiates the join process.
func (d *DCFE) Join() error {
	return d.lifecycle.Join()
}

// Leave initiates graceful departure.
func (d *DCFE) Leave() error {
	return d.lifecycle.Leave()
}

// Registry returns the node registry.
func (d *DCFE) Registry() *NodeRegistry { return d.registry }

// Lifecycle returns the node lifecycle manager.
func (d *DCFE) Lifecycle() *NodeLifecycle { return d.lifecycle }

// Membership returns the membership manager.
func (d *DCFE) Membership() *MembershipManager { return d.membership }

// Capabilities returns the capability discovery manager.
func (d *DCFE) Capabilities() *CapabilityDiscovery { return d.caps }

// Metadata returns the metadata store.
func (d *DCFE) Metadata() *MetadataStore { return d.metadata }

// ClusterState returns the cluster state tracker.
func (d *DCFE) ClusterState() *ClusterState { return d.cluster }

// Trust returns the trust store.
func (d *DCFE) Trust() *TrustStore { return d.trust }

// Federation returns the federation manager.
func (d *DCFE) Federation() *FederationManager { return d.federation }

// Sync returns the synchronization engine.
func (d *DCFE) Sync() *SyncEngine { return d.sync }

// Health returns the distributed health tracker.
func (d *DCFE) Health() *DistributedHealth { return d.health }

// Observability returns the observability helper.
func (d *DCFE) Observability() *DCFEObservability { return d.observability }

// FedGuard returns the federation guard.
func (d *DCFE) FedGuard() *FederationGuard { return d.fedGuard }

// State returns the current DCFE engine state.
func (d *DCFE) State() DCFEState {
	return DCFEState(d.state.Load())
}

// Config returns the DCFE configuration.
func (d *DCFE) Config() Config {
	return d.cfg
}

// healthCheckLoop periodically updates cluster state.
func (d *DCFE) healthCheckLoop() {
	defer d.wg.Done()
	ticker := time.NewTicker(d.cfg.HealthCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			d.cluster.Update(d.registry)
		case <-d.stopCh:
			return
		}
	}
}
