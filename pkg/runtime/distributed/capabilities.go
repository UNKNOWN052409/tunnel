package distributed

import (
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Capability Discovery
// ──────────────────────────────────────────────

// CapabilityDiscovery manages advertised and discovered capabilities.
type CapabilityDiscovery struct {
	local *CapabilitySet
	peers map[NodeID]*CapabilitySet
	reg   *NodeRegistry
	mu    sync.RWMutex
}

// NewCapabilityDiscovery creates a new capability discovery manager.
func NewCapabilityDiscovery(reg *NodeRegistry) *CapabilityDiscovery {
	return &CapabilityDiscovery{
		local: NewCapabilitySet(),
		peers: make(map[NodeID]*CapabilitySet),
		reg:   reg,
	}
}

// Advertise registers a local capability for discovery.
func (cd *CapabilityDiscovery) Advertise(cap Capability) {
	cd.local.Add(cap)
	_ = cd.reg.UpdateCapability(cd.reg.SelfID(), cap)
}

// Unadvertise removes a local capability from discovery.
func (cd *CapabilityDiscovery) Unadvertise(name string) {
	cd.local.Remove(name)
	_ = cd.reg.RemoveCapability(cd.reg.SelfID(), name)
}

// Discover returns capabilities advertised by all peers for a given name.
func (cd *CapabilityDiscovery) Discover(name string) map[NodeID]Capability {
	cd.mu.RLock()
	defer cd.mu.RUnlock()

	result := make(map[NodeID]Capability)

	// Include local
	if c, ok := cd.local.Get(name); ok {
		result[cd.reg.SelfID()] = c
	}

	// Include peers
	for nodeID, caps := range cd.peers {
		if c, ok := caps.Get(name); ok {
			result[nodeID] = c
		}
	}

	return result
}

// Match finds nodes that have a capability matching the given requirements.
// If versionMin is empty, any version matches.
func (cd *CapabilityDiscovery) Match(name string, versionMin string) []NodeID {
	cd.mu.RLock()
	defer cd.mu.RUnlock()

	var result []NodeID

	// Check local
	if c, ok := cd.local.Get(name); ok {
		if versionMin == "" || CompareSemver(c.Version, versionMin) >= 0 {
			result = append(result, cd.reg.SelfID())
		}
	}

	// Check peers
	for nodeID, caps := range cd.peers {
		if c, ok := caps.Get(name); ok {
			if versionMin == "" || CompareSemver(c.Version, versionMin) >= 0 {
				result = append(result, nodeID)
			}
		}
	}

	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })
	return result
}

// List returns all capabilities known to this node (local + discovered).
func (cd *CapabilityDiscovery) List() map[string]map[NodeID]Capability {
	cd.mu.RLock()
	defer cd.mu.RUnlock()

	result := make(map[string]map[NodeID]Capability)

	addToList := func(cap Capability, nodeID NodeID) {
		if _, ok := result[cap.Name]; !ok {
			result[cap.Name] = make(map[NodeID]Capability)
		}
		result[cap.Name][nodeID] = cap
	}

	for _, c := range cd.local.List() {
		addToList(c, cd.reg.SelfID())
	}

	for nodeID, caps := range cd.peers {
		for _, c := range caps.List() {
			addToList(c, nodeID)
		}
	}

	return result
}

// UpdatePeerCapabilities updates the capabilities for a remote peer.
func (cd *CapabilityDiscovery) UpdatePeerCapabilities(nodeID NodeID, caps *CapabilitySet) {
	cd.mu.Lock()
	defer cd.mu.Unlock()
	cd.peers[nodeID] = caps
}

// RemovePeer removes capabilities for a departed peer.
func (cd *CapabilityDiscovery) RemovePeer(nodeID NodeID) {
	cd.mu.Lock()
	defer cd.mu.Unlock()
	delete(cd.peers, nodeID)
}

// LocalCapabilities returns the local capability set.
func (cd *CapabilityDiscovery) LocalCapabilities() *CapabilitySet {
	return cd.local
}

// ──────────────────────────────────────────────
// Standard capability names
// ──────────────────────────────────────────────

// Standard capability name constants.
const (
	CapTransportTCP         = "transport.tcp"
	CapTransportUDP         = "transport.udp"
	CapTransportTLS         = "transport.tls"
	CapTransportUDS         = "transport.uds"
	CapTransportHTTP11      = "transport.http11"
	CapTunnelDirect         = "tunnel.direct"
	CapTunnelRelay          = "tunnel.relay"
	CapTunnelNAT            = "tunnel.nat"
	CapRoutingBasic         = "routing.basic"
	CapRoutingAdvanced      = "routing.advanced"
	CapRoutingQoS           = "routing.qos"
	CapPluginGo             = "plugin.go"
	CapPluginWASM           = "plugin.wasm"
	CapFeatureEncryption    = "feature.encryption"
	CapFeatureCompression   = "feature.compression"
	CapFeatureFederation    = "feature.federation"
	CapFeatureObservability = "feature.observability"
)

// ──────────────────────────────────────────────
// Metadata Store
// ──────────────────────────────────────────────

// MetadataStore provides a versioned key-value store for cluster metadata.
type MetadataStore struct {
	mu      sync.RWMutex
	data    map[string]MetadataEntry
	version uint64
}

// MetadataEntry is a single key-value entry with version tracking.
type MetadataEntry struct {
	Key       string      `json:"key"`
	Value     interface{} `json:"value"`
	Version   uint64      `json:"version"`
	NodeID    NodeID      `json:"node_id"`
	Timestamp time.Time   `json:"timestamp"`
}

// NewMetadataStore creates a new metadata store.
func NewMetadataStore() *MetadataStore {
	return &MetadataStore{
		data: make(map[string]MetadataEntry),
	}
}

// Set stores a metadata value.
func (ms *MetadataStore) Set(key string, value interface{}) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.version++
	ms.data[key] = MetadataEntry{
		Key:       key,
		Value:     value,
		Version:   ms.version,
		Timestamp: time.Now(),
	}
}

// SetWithOwner stores a metadata value with node ownership.
func (ms *MetadataStore) SetWithOwner(key string, value interface{}, nodeID NodeID) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.version++
	ms.data[key] = MetadataEntry{
		Key:       key,
		Value:     value,
		Version:   ms.version,
		NodeID:    nodeID,
		Timestamp: time.Now(),
	}
}

// Get retrieves a metadata value.
func (ms *MetadataStore) Get(key string) (interface{}, bool) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	entry, ok := ms.data[key]
	if !ok {
		return nil, false
	}
	return entry.Value, true
}

// GetEntry retrieves the full metadata entry.
func (ms *MetadataStore) GetEntry(key string) (MetadataEntry, bool) {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	entry, ok := ms.data[key]
	return entry, ok
}

// Delete removes a metadata key.
func (ms *MetadataStore) Delete(key string) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	delete(ms.data, key)
	ms.version++
}

// List returns all metadata entries.
func (ms *MetadataStore) List() []MetadataEntry {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	result := make([]MetadataEntry, 0, len(ms.data))
	for _, entry := range ms.data {
		result = append(result, entry)
	}
	return result
}

// Snapshot returns all entries as a map.
func (ms *MetadataStore) Snapshot() map[string]MetadataEntry {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	result := make(map[string]MetadataEntry, len(ms.data))
	for k, v := range ms.data {
		result[k] = v
	}
	return result
}

// Merge applies entries from a remote source. Last-write-wins by version.
func (ms *MetadataStore) Merge(entries []MetadataEntry) int {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	merged := 0
	for _, entry := range entries {
		existing, exists := ms.data[entry.Key]
		if !exists || entry.Version > existing.Version {
			ms.data[entry.Key] = entry
			merged++
		}
	}
	if merged > 0 {
		ms.version++
	}
	return merged
}

// Version returns the store's current version.
func (ms *MetadataStore) Version() uint64 {
	ms.mu.RLock()
	defer ms.mu.RUnlock()
	return ms.version
}

// Clear removes all entries.
func (ms *MetadataStore) Clear() {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	ms.data = make(map[string]MetadataEntry)
	ms.version++
}

// ──────────────────────────────────────────────
// Cluster State
// ──────────────────────────────────────────────

// ClusterState holds aggregated cluster-wide state.
type ClusterState struct {
	mu              sync.RWMutex
	Name            string            `json:"name"`
	Epoch           uint64            `json:"epoch"`
	NodeCount       int               `json:"node_count"`
	ActiveCount     int               `json:"active_count"`
	FailedCount     int               `json:"failed_count"`
	StateCounts     map[NodeState]int `json:"state_counts"`
	CapDistribution map[string]int    `json:"capability_distribution"`
	HealthSummary   HealthStatus      `json:"health_summary"`
	UpdatedAt       time.Time         `json:"updated_at"`
}

// NewClusterState creates a new cluster state tracker.
func NewClusterState(name string) *ClusterState {
	return &ClusterState{
		Name:            name,
		StateCounts:     make(map[NodeState]int),
		CapDistribution: make(map[string]int),
	}
}

// Update refreshes the cluster state from the registry.
func (cs *ClusterState) Update(registry *NodeRegistry) {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	cs.Epoch++
	nodes := registry.List()
	cs.NodeCount = len(nodes)
	cs.ActiveCount = 0
	cs.FailedCount = 0
	cs.StateCounts = make(map[NodeState]int)
	cs.CapDistribution = make(map[string]int)

	worstHealth := HealthOK

	for _, node := range nodes {
		cs.StateCounts[node.State]++
		if node.State == NodeActive {
			cs.ActiveCount++
		}
		if node.State == NodeFailed {
			cs.FailedCount++
		}

		// Aggregate capabilities
		if node.Capabilities != nil {
			for _, c := range node.Capabilities.List() {
				cs.CapDistribution[c.Name]++
			}
		}

		// Track worst health
		hs := HealthOK
		if node.State == NodeFailed || node.State == NodeIsolated {
			hs = HealthCritical
		} else if node.HealthScore < 0.5 {
			hs = HealthDegraded
		}
		if hs > worstHealth {
			worstHealth = hs
		}
	}

	cs.HealthSummary = worstHealth
	cs.UpdatedAt = time.Now()
}

// Snapshot returns a copy of the current cluster state.
func (cs *ClusterState) Snapshot() ClusterState {
	cs.mu.RLock()
	defer cs.mu.RUnlock()

	stateCounts := make(map[NodeState]int, len(cs.StateCounts))
	for k, v := range cs.StateCounts {
		stateCounts[k] = v
	}
	capDist := make(map[string]int, len(cs.CapDistribution))
	for k, v := range cs.CapDistribution {
		capDist[k] = v
	}

	return ClusterState{
		Name:            cs.Name,
		Epoch:           cs.Epoch,
		NodeCount:       cs.NodeCount,
		ActiveCount:     cs.ActiveCount,
		FailedCount:     cs.FailedCount,
		StateCounts:     stateCounts,
		CapDistribution: capDist,
		HealthSummary:   cs.HealthSummary,
		UpdatedAt:       cs.UpdatedAt,
	}
}
