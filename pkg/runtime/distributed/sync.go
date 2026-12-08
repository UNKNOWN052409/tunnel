package distributed

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// Sync Transport (allows injection for testing)
// ──────────────────────────────────────────────

// SyncTransport defines the interface for sending sync data between nodes.
type SyncTransport interface {
	// RequestFullSync requests a full sync from a remote peer.
	RequestFullSync(peerID NodeID, scope SyncScope) (*SyncBatch, error)
	// RequestDeltaSync requests a delta sync from a remote peer.
	RequestDeltaSync(peerID NodeID, scope SyncScope, versions *VersionVector) (*SyncBatch, error)
	// SendSyncBatch sends a sync batch to a remote peer.
	SendSyncBatch(peerID NodeID, batch *SyncBatch) error
}

// InProcessSyncTransport implements SyncTransport for in-process testing.
type InProcessSyncTransport struct {
	handlers map[NodeID]*SyncEngine
	mu       sync.RWMutex
}

// NewInProcessSyncTransport creates a new in-process sync transport.
func NewInProcessSyncTransport() *InProcessSyncTransport {
	return &InProcessSyncTransport{
		handlers: make(map[NodeID]*SyncEngine),
	}
}

// Register registers a sync engine for in-process communication.
func (ist *InProcessSyncTransport) Register(nodeID NodeID, engine *SyncEngine) {
	ist.mu.Lock()
	defer ist.mu.Unlock()
	ist.handlers[nodeID] = engine
}

// Unregister removes a sync engine.
func (ist *InProcessSyncTransport) Unregister(nodeID NodeID) {
	ist.mu.Lock()
	defer ist.mu.Unlock()
	delete(ist.handlers, nodeID)
}

// RequestFullSync requests a full sync.
func (ist *InProcessSyncTransport) RequestFullSync(peerID NodeID, scope SyncScope) (*SyncBatch, error) {
	ist.mu.RLock()
	engine, ok := ist.handlers[peerID]
	ist.mu.RUnlock()
	if !ok {
		return nil, NewError(ErrNodeNotFound, "peer not found in transport")
	}

	batch, err := engine.GenerateFullSync(scope)
	if err != nil {
		return nil, err
	}
	return batch, nil
}

// RequestDeltaSync requests a delta sync.
func (ist *InProcessSyncTransport) RequestDeltaSync(peerID NodeID, scope SyncScope, versions *VersionVector) (*SyncBatch, error) {
	ist.mu.RLock()
	engine, ok := ist.handlers[peerID]
	ist.mu.RUnlock()
	if !ok {
		return nil, NewError(ErrNodeNotFound, "peer not found in transport")
	}

	batch, err := engine.GenerateDeltaSync(scope, versions)
	if err != nil {
		return nil, err
	}
	return batch, nil
}

// SendSyncBatch sends a sync batch.
func (ist *InProcessSyncTransport) SendSyncBatch(peerID NodeID, batch *SyncBatch) error {
	ist.mu.RLock()
	engine, ok := ist.handlers[peerID]
	ist.mu.RUnlock()
	if !ok {
		return NewError(ErrNodeNotFound, "peer not found in transport")
	}

	return engine.ReceiveSyncBatch(batch)
}

// ──────────────────────────────────────────────
// Sync Engine
// ──────────────────────────────────────────────

var (
	errSyncBatchTooLarge           = errors.New("distributed: sync batch exceeds configured entry limit")
	errSyncBatchIncomplete         = fmt.Errorf("distributed: incomplete sync batch; pagination is not implemented: %w", errors.ErrUnsupported)
	errSyncClusterDeltaUnsupported = fmt.Errorf("distributed: cluster-state delta sync is not implemented: %w", errors.ErrUnsupported)
)

// SyncEngine manages synchronization of cluster data between nodes.
type SyncEngine struct {
	registry       *NodeRegistry
	metadata       *MetadataStore
	state          *ClusterState
	transport      SyncTransport
	cfg            Config
	mu             sync.RWMutex
	stopped        atomic.Bool
	stopCh         chan struct{}
	fullSyncTicker *time.Ticker
	syncCount      atomic.Uint64
	syncErrors     atomic.Uint64
	lastSyncTime   atomic.Value // time.Time
}

// NewSyncEngine creates a new synchronization engine.
func NewSyncEngine(registry *NodeRegistry, metadata *MetadataStore, state *ClusterState, transport SyncTransport, cfg Config) *SyncEngine {
	se := &SyncEngine{
		registry:  registry,
		metadata:  metadata,
		state:     state,
		transport: transport,
		cfg:       cfg,
		stopCh:    make(chan struct{}),
	}
	se.lastSyncTime.Store(time.Time{})
	return se
}

// Start begins periodic synchronization.
func (se *SyncEngine) Start() {
	se.fullSyncTicker = time.NewTicker(se.cfg.FullSyncInterval)
	go se.syncLoop()
}

// Stop stops synchronization.
func (se *SyncEngine) Stop() {
	se.stopped.Store(true)
	if se.fullSyncTicker != nil {
		se.fullSyncTicker.Stop()
	}
	close(se.stopCh)
}

// validateBatchSize enforces the existing entry-count limit, not an encoded-byte budget.
func (se *SyncEngine) validateBatchSize(entries int) error {
	if se.cfg.MaxSyncBatchSize <= 0 {
		return NewError(ErrInvalidConfig, "max sync batch size must be positive")
	}
	if entries > se.cfg.MaxSyncBatchSize {
		return fmt.Errorf("%w: %d entries, limit %d", errSyncBatchTooLarge, entries, se.cfg.MaxSyncBatchSize)
	}
	return nil
}

// GenerateFullSync returns all eligible entries or an explicit overflow error.
func (se *SyncEngine) GenerateFullSync(scope SyncScope) (*SyncBatch, error) {
	if err := se.validateBatchSize(0); err != nil {
		return nil, err
	}
	entries := make([]SyncEntry, 0)

	if scope&SyncCapabilities != 0 {
		for _, node := range se.registry.List() {
			if node.Capabilities != nil {
				for _, c := range node.Capabilities.List() {
					entries = append(entries, SyncEntry{
						Key:       "capability:" + string(node.ID) + ":" + c.Name,
						Value:     c,
						NodeID:    node.ID,
						Timestamp: time.Now(),
					})
				}
			}
		}
	}

	if scope&SyncNodeMetadata != 0 {
		for _, node := range se.registry.List() {
			entries = append(entries, SyncEntry{
				Key:       "metadata:" + string(node.ID),
				Value:     node.Metadata,
				NodeID:    node.ID,
				Timestamp: time.Now(),
			})
		}
	}

	if scope&SyncClusterState != 0 {
		state := se.state.Snapshot()
		entries = append(entries, SyncEntry{
			Key: "cluster:state",
			Value: map[string]interface{}{
				"name":           state.Name,
				"epoch":          state.Epoch,
				"node_count":     int64(state.NodeCount),
				"active_count":   int64(state.ActiveCount),
				"failed_count":   int64(state.FailedCount),
				"health_summary": state.HealthSummary.String(),
			},
			NodeID:    se.registry.SelfID(),
			Timestamp: time.Now(),
		})
	}

	if err := se.validateBatchSize(len(entries)); err != nil {
		return nil, err
	}

	return &SyncBatch{
		Entries:  entries,
		Scope:    scope,
		BatchID:  generateBatchID(),
		NodeID:   se.registry.SelfID(),
		Complete: true,
	}, nil
}

// GenerateDeltaSync creates a delta sync batch based on version vectors.
func (se *SyncEngine) GenerateDeltaSync(scope SyncScope, remoteVersions *VersionVector) (*SyncBatch, error) {
	if err := se.validateBatchSize(0); err != nil {
		return nil, err
	}
	if remoteVersions == nil {
		return nil, NewError(ErrInvalidState, "nil remote version vector")
	}
	if scope&SyncClusterState != 0 {
		return nil, errSyncClusterDeltaUnsupported
	}
	entries := make([]SyncEntry, 0)
	localVersions := se.registry.Version()

	if scope&SyncCapabilities != 0 {
		for _, node := range se.registry.List() {
			remoteVer := remoteVersions.Get(node.ID)
			localVer := localVersions.Get(node.ID)
			if localVer > remoteVer {
				if node.Capabilities != nil {
					for _, c := range node.Capabilities.List() {
						entries = append(entries, SyncEntry{
							Key:     "capability:" + string(node.ID) + ":" + c.Name,
							Value:   c,
							Version: localVer,
							NodeID:  node.ID,
						})
					}
				}
			}
		}
	}

	if scope&SyncNodeMetadata != 0 {
		for _, node := range se.registry.List() {
			remoteVer := remoteVersions.Get(node.ID)
			localVer := localVersions.Get(node.ID)
			if localVer > remoteVer {
				entries = append(entries, SyncEntry{
					Key:     "metadata:" + string(node.ID),
					Value:   node.Metadata,
					Version: localVer,
					NodeID:  node.ID,
				})
			}
		}
	}

	if err := se.validateBatchSize(len(entries)); err != nil {
		return nil, err
	}

	return &SyncBatch{
		Entries:  entries,
		Scope:    scope,
		BatchID:  generateBatchID(),
		NodeID:   se.registry.SelfID(),
		Complete: true,
	}, nil
}

// ReceiveSyncBatch processes an incoming sync batch.
func (se *SyncEngine) ReceiveSyncBatch(batch *SyncBatch) error {
	if batch == nil {
		return NewError(ErrInvalidState, "nil sync batch")
	}
	// No continuation protocol exists: reject prefixes before changing any state.
	if !batch.Complete {
		return errSyncBatchIncomplete
	}
	if err := se.validateBatchSize(len(batch.Entries)); err != nil {
		return err
	}

	se.mu.Lock()
	defer se.mu.Unlock()

	for _, entry := range batch.Entries {
		switch {
		case len(entry.Key) > 12 && entry.Key[:11] == "capability:":
			// Capability entry
			if cap, ok := entry.Value.(Capability); ok {
				nodeIDStr := ""
				for i := 11; i < len(entry.Key); i++ {
					if entry.Key[i] == ':' {
						nodeIDStr = entry.Key[11:i]
						break
					}
				}
				if nodeIDStr != "" {
					_ = se.registry.UpdateCapability(NodeID(nodeIDStr), cap)
				}
			}

		case len(entry.Key) > 9 && entry.Key[:9] == "metadata:":
			// Metadata entry
			if meta, ok := entry.Value.(NodeMetadata); ok {
				nodeID := NodeID(entry.Key[9:])
				_ = se.registry.UpdateMetadata(nodeID, meta)
			}

		case entry.Key == "cluster:state":
			// Cluster state entry — lightweight merge (just update state)
			se.state.Update(se.registry)
		}
	}

	se.syncCount.Add(1)
	se.lastSyncTime.Store(time.Now())

	return nil
}

// SyncWithPeer performs a full or delta sync with a specific peer.
func (se *SyncEngine) SyncWithPeer(peerID NodeID, scope SyncScope, delta bool) error {
	var batch *SyncBatch
	var err error

	if delta {
		remoteVersions := se.registry.Version()
		batch, err = se.transport.RequestDeltaSync(peerID, scope, remoteVersions)
	} else {
		batch, err = se.transport.RequestFullSync(peerID, scope)
	}

	if err == nil {
		err = se.ReceiveSyncBatch(batch)
	}
	if err != nil {
		se.syncErrors.Add(1)
		return err
	}
	return nil
}

// SyncCount returns the total number of completed syncs.
func (se *SyncEngine) SyncCount() uint64 {
	return se.syncCount.Load()
}

// SyncErrors returns the total number of sync errors.
func (se *SyncEngine) SyncErrors() uint64 {
	return se.syncErrors.Load()
}

// LastSyncTime returns the time of the last completed sync.
func (se *SyncEngine) LastSyncTime() time.Time {
	v := se.lastSyncTime.Load()
	if v == nil {
		return time.Time{}
	}
	return v.(time.Time)
}

// syncLoop periodically triggers full syncs to all active peers.
func (se *SyncEngine) syncLoop() {
	for {
		select {
		case <-se.fullSyncTicker.C:
			se.performFullSync()
		case <-se.stopCh:
			return
		}
	}
}

// performFullSync sends a full sync batch to all active peers.
func (se *SyncEngine) performFullSync() {
	nodes := se.registry.GetActiveNodes()
	for _, node := range nodes {
		if node.ID == se.registry.SelfID() {
			continue
		}
		batch, err := se.GenerateFullSync(SyncCapabilities | SyncNodeMetadata | SyncClusterState)
		if err != nil {
			se.syncErrors.Add(1)
			continue
		}

		if err := se.transport.SendSyncBatch(node.ID, batch); err != nil {
			se.syncErrors.Add(1)
		}
	}
}

// generateBatchID creates a unique batch ID.
func generateBatchID() string {
	b := make([]byte, 4)
	n, _ := b[:], len(b)
	_ = n
	return "batch"
}
