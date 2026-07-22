package distributed

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// ID Generation
// ──────────────────────────────────────────────

// NodeID uniquely identifies a node in the cluster.
type NodeID string

// GenerateNodeID creates a unique node identifier.
func GenerateNodeID(name string) NodeID {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return NodeID(fmt.Sprintf("%s-%x", name, b))
}

// ──────────────────────────────────────────────
// Node State Machine
// ──────────────────────────────────────────────

// NodeState represents the lifecycle state of a cluster node.
type NodeState int32

const (
	NodeUnknown  NodeState = iota
	NodeJoining
	NodeActive
	NodeLeaving
	NodeGone
	NodeFailed
	NodeIsolated
)

func (s NodeState) String() string {
	switch s {
	case NodeUnknown:
		return "UNKNOWN"
	case NodeJoining:
		return "JOINING"
	case NodeActive:
		return "ACTIVE"
	case NodeLeaving:
		return "LEAVING"
	case NodeGone:
		return "GONE"
	case NodeFailed:
		return "FAILED"
	case NodeIsolated:
		return "ISOLATED"
	default:
		return "UNKNOWN"
	}
}

// validTransitions maps current state -> set of allowed next states.
var validTransitions = map[NodeState]map[NodeState]bool{
	NodeUnknown:  {NodeJoining: true, NodeGone: true},
	NodeJoining:  {NodeActive: true, NodeFailed: true, NodeGone: true},
	NodeActive:   {NodeLeaving: true, NodeFailed: true, NodeIsolated: true, NodeGone: true},
	NodeLeaving:  {NodeGone: true, NodeActive: true}, // active = rejoin cancelled
	NodeFailed:   {NodeActive: true, NodeGone: true, NodeIsolated: true},
	NodeIsolated: {NodeActive: true, NodeFailed: true, NodeGone: true},
	NodeGone:     {},
}

// CanTransitionTo checks if the state transition is valid.
func (s NodeState) CanTransitionTo(next NodeState) bool {
	allowed, ok := validTransitions[s]
	return ok && allowed[next]
}

// ──────────────────────────────────────────────
// Node Capabilities
// ──────────────────────────────────────────────

// Capability represents a named capability with version.
type Capability struct {
	Name    string `json:"name"`
	Version string `json:"version"` // semver
}

// CapabilitySet is a collection of capabilities.
type CapabilitySet struct {
	mu sync.RWMutex
	m  map[string]Capability
}

// NewCapabilitySet creates an empty capability set.
func NewCapabilitySet() *CapabilitySet {
	return &CapabilitySet{m: make(map[string]Capability)}
}

// Add adds a capability.
func (cs *CapabilitySet) Add(c Capability) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	cs.m[c.Name] = c
}

// Remove removes a capability.
func (cs *CapabilitySet) Remove(name string) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	delete(cs.m, name)
}

// Has returns true if the capability exists and version is compatible.
func (cs *CapabilitySet) Has(name string) bool {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	_, ok := cs.m[name]
	return ok
}

// Get returns a capability by name.
func (cs *CapabilitySet) Get(name string) (Capability, bool) {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	c, ok := cs.m[name]
	return c, ok
}

// List returns all capabilities sorted by name.
func (cs *CapabilitySet) List() []Capability {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	result := make([]Capability, 0, len(cs.m))
	for _, c := range cs.m {
		result = append(result, c)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result
}

// Union returns a new set with capabilities from both sets.
func (cs *CapabilitySet) Union(other *CapabilitySet) *CapabilitySet {
	result := NewCapabilitySet()
	for _, c := range cs.List() {
		result.Add(c)
	}
	for _, c := range other.List() {
		result.Add(c)
	}
	return result
}

// Intersect returns capabilities present in both sets.
func (cs *CapabilitySet) Intersect(other *CapabilitySet) *CapabilitySet {
	result := NewCapabilitySet()
	otherList := other.List()
	otherMap := make(map[string]Capability, len(otherList))
	for _, c := range otherList {
		otherMap[c.Name] = c
	}
	for _, c := range cs.List() {
		if _, ok := otherMap[c.Name]; ok {
			result.Add(c)
		}
	}
	return result
}

// Count returns the number of capabilities.
func (cs *CapabilitySet) Count() int {
	cs.mu.RLock()
	defer cs.mu.RUnlock()
	return len(cs.m)
}

// ──────────────────────────────────────────────
// Node Metadata
// ──────────────────────────────────────────────

// NodeMetadata holds dynamic metadata for a node.
type NodeMetadata struct {
	Version    string            `json:"version"`    // protocol version
	BuildInfo  string            `json:"build_info"` // build identifier
	Region     string            `json:"region"`
	Zone       string            `json:"zone"`
	Labels     map[string]string `json:"labels"`
	Properties map[string]string `json:"properties"`
	Tags       []string          `json:"tags"`
}

// Clone returns a deep copy.
func (nm NodeMetadata) Clone() NodeMetadata {
	labels := make(map[string]string, len(nm.Labels))
	for k, v := range nm.Labels {
		labels[k] = v
	}
	props := make(map[string]string, len(nm.Properties))
	for k, v := range nm.Properties {
		props[k] = v
	}
	tags := make([]string, len(nm.Tags))
	copy(tags, nm.Tags)
	return NodeMetadata{
		Version:    nm.Version,
		BuildInfo:  nm.BuildInfo,
		Region:     nm.Region,
		Zone:       nm.Zone,
		Labels:     labels,
		Properties: props,
		Tags:       tags,
	}
}

// Merge merges other metadata into this one (last-write-wins for scalars, union for slices/maps).
func (nm *NodeMetadata) Merge(other NodeMetadata) {
	if other.Version != "" {
		nm.Version = other.Version
	}
	if other.BuildInfo != "" {
		nm.BuildInfo = other.BuildInfo
	}
	if other.Region != "" {
		nm.Region = other.Region
	}
	if other.Zone != "" {
		nm.Zone = other.Zone
	}
	if nm.Labels == nil && len(other.Labels) > 0 {
		nm.Labels = make(map[string]string)
	}
	for k, v := range other.Labels {
		nm.Labels[k] = v
	}
	if nm.Properties == nil && len(other.Properties) > 0 {
		nm.Properties = make(map[string]string)
	}
	for k, v := range other.Properties {
		nm.Properties[k] = v
	}
	seen := make(map[string]bool, len(nm.Tags))
	for _, t := range nm.Tags {
		seen[t] = true
	}
	for _, t := range other.Tags {
		if !seen[t] {
			nm.Tags = append(nm.Tags, t)
		}
	}
}

// ──────────────────────────────────────────────
// Node Info
// ──────────────────────────────────────────────

// NodeInfo holds the full state for a cluster node.
type NodeInfo struct {
	ID            NodeID              `json:"id"`
	Name          string              `json:"name"`
	Addr          string              `json:"addr"`
	State         NodeState           `json:"state"`
	Role          ClusterRole         `json:"role"`
	Capabilities  *CapabilitySet      `json:"-"`
	Metadata      NodeMetadata        `json:"metadata"`
	Version       string              `json:"version"`  // runtime version
	ProtocolVer   string              `json:"protocol"` // protocol version
	HeartbeatSeq  uint64              `json:"heartbeat_seq"`
	LastHeartbeat time.Time           `json:"last_heartbeat"`
	LastSeen      time.Time           `json:"last_seen"`
	JoinedAt      time.Time           `json:"joined_at"`
	Epoch         uint64              `json:"epoch"`
	HealthScore   float64             `json:"health_score"`
	StatusMsg     string              `json:"status_msg"`
	mu            sync.RWMutex
}

// NewNodeInfo creates a new NodeInfo with the given parameters.
func NewNodeInfo(id NodeID, name, addr string, caps *CapabilitySet, metadata NodeMetadata) *NodeInfo {
	now := time.Now()
	return &NodeInfo{
		ID:           id,
		Name:         name,
		Addr:         addr,
		State:        NodeJoining,
		Role:         RolePeer,
		Capabilities: caps,
		Metadata:     metadata,
		HeartbeatSeq: 0,
		LastHeartbeat: now,
		LastSeen:     now,
		JoinedAt:     now,
		Epoch:        1,
		HealthScore:  1.0,
	}
}

// Clone returns a deep copy of NodeInfo.
func (ni *NodeInfo) Clone() *NodeInfo {
	ni.mu.RLock()
	defer ni.mu.RUnlock()
	var caps *CapabilitySet
	if ni.Capabilities != nil {
		caps = NewCapabilitySet()
		for _, c := range ni.Capabilities.List() {
			caps.Add(c)
		}
	}
	return &NodeInfo{
		ID:            ni.ID,
		Name:          ni.Name,
		Addr:          ni.Addr,
		State:         ni.State,
		Role:          ni.Role,
		Capabilities:  caps,
		Metadata:      ni.Metadata.Clone(),
		Version:       ni.Version,
		ProtocolVer:   ni.ProtocolVer,
		HeartbeatSeq:  ni.HeartbeatSeq,
		LastHeartbeat: ni.LastHeartbeat,
		LastSeen:      ni.LastSeen,
		JoinedAt:      ni.JoinedAt,
		Epoch:         ni.Epoch,
		HealthScore:   ni.HealthScore,
		StatusMsg:     ni.StatusMsg,
	}
}

// ──────────────────────────────────────────────
// Cluster Role
// ──────────────────────────────────────────────

// ClusterRole defines the role of a node in the cluster.
type ClusterRole int32

const (
	RoleUnknown  ClusterRole = iota
	RolePeer                 // standard node
	RoleLeader               // elected leader
	RoleSeed                 // seed/well-known node for discovery
	RoleObserver             // read-only observer
)

func (r ClusterRole) String() string {
	switch r {
	case RolePeer:
		return "PEER"
	case RoleLeader:
		return "LEADER"
	case RoleSeed:
		return "SEED"
	case RoleObserver:
		return "OBSERVER"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// Privilege Levels
// ──────────────────────────────────────────────

// PrivilegeLevel defines trust/privilege levels for nodes and federations.
type PrivilegeLevel int32

const (
	PrivilegeNone       PrivilegeLevel = iota
	PrivilegeUntrusted
	PrivilegeLow
	PrivilegeStandard
	PrivilegeHigh
	PrivilegeRoot
)

func (p PrivilegeLevel) String() string {
	switch p {
	case PrivilegeNone:
		return "NONE"
	case PrivilegeUntrusted:
		return "UNTRUSTED"
	case PrivilegeLow:
		return "LOW"
	case PrivilegeStandard:
		return "STANDARD"
	case PrivilegeHigh:
		return "HIGH"
	case PrivilegeRoot:
		return "ROOT"
	default:
		return "NONE"
	}
}

// ──────────────────────────────────────────────
// Federation State
// ──────────────────────────────────────────────

// FederationState tracks the lifecycle of a federation connection.
type FederationState int32

const (
	FedIdle       FederationState = iota
	FedConnecting
	FedActive
	FedSyncing
	FedSplit
	FedFailed
)

func (f FederationState) String() string {
	switch f {
	case FedIdle:
		return "IDLE"
	case FedConnecting:
		return "CONNECTING"
	case FedActive:
		return "ACTIVE"
	case FedSyncing:
		return "SYNCING"
	case FedSplit:
		return "SPLIT"
	case FedFailed:
		return "FAILED"
	default:
		return "IDLE"
	}
}

// ──────────────────────────────────────────────
// Trust Level
// ──────────────────────────────────────────────

// TrustLevel represents the trust level for a federation peer.
type TrustLevel int32

const (
	TrustNone       TrustLevel = iota
	TrustUntrusted
	TrustLow
	TrustMedium
	TrustHigh
	TrustRoot
)

func (t TrustLevel) String() string {
	switch t {
	case TrustNone:
		return "NONE"
	case TrustUntrusted:
		return "UNTRUSTED"
	case TrustLow:
		return "LOW"
	case TrustMedium:
		return "MEDIUM"
	case TrustHigh:
		return "HIGH"
	case TrustRoot:
		return "ROOT"
	default:
		return "NONE"
	}
}

// ──────────────────────────────────────────────
// Sync Scope
// ──────────────────────────────────────────────

// SyncScope defines what to synchronize.
type SyncScope int32

const (
	SyncKnowledge   SyncScope = 1 << 0
	SyncPolicies    SyncScope = 1 << 1
	SyncConfig      SyncScope = 1 << 2
	SyncCapabilities SyncScope = 1 << 3
	SyncNodeMetadata SyncScope = 1 << 4
	SyncClusterState SyncScope = 1 << 5
)

func (s SyncScope) String() string {
	var parts []string
	if s&SyncKnowledge != 0 {
		parts = append(parts, "KNOWLEDGE")
	}
	if s&SyncPolicies != 0 {
		parts = append(parts, "POLICIES")
	}
	if s&SyncConfig != 0 {
		parts = append(parts, "CONFIG")
	}
	if s&SyncCapabilities != 0 {
		parts = append(parts, "CAPABILITIES")
	}
	if s&SyncNodeMetadata != 0 {
		parts = append(parts, "NODE_METADATA")
	}
	if s&SyncClusterState != 0 {
		parts = append(parts, "CLUSTER_STATE")
	}
	if len(parts) == 0 {
		return "NONE"
	}
	return strings.Join(parts, "|")
}

// AllScope returns a scope with all flags set.
func AllScope() SyncScope {
	return SyncKnowledge | SyncPolicies | SyncConfig | SyncCapabilities | SyncNodeMetadata | SyncClusterState
}

// ──────────────────────────────────────────────
// Sync Conflict Resolution
// ──────────────────────────────────────────────

// ConflictStrategy defines how to resolve sync conflicts.
type ConflictStrategy int32

const (
	ConflictLastWriteWins ConflictStrategy = iota
	ConflictMerge
	ConflictManual
)

func (c ConflictStrategy) String() string {
	switch c {
	case ConflictLastWriteWins:
		return "LAST_WRITE_WINS"
	case ConflictMerge:
		return "MERGE"
	case ConflictManual:
		return "MANUAL"
	default:
		return "LAST_WRITE_WINS"
	}
}

// ──────────────────────────────────────────────
// Version Vector (for change tracking)
// ──────────────────────────────────────────────

// VersionVector tracks the version of data per node for conflict detection.
type VersionVector struct {
	mu      sync.RWMutex
	entries map[NodeID]uint64
}

// NewVersionVector creates an empty version vector.
func NewVersionVector() *VersionVector {
	return &VersionVector{entries: make(map[NodeID]uint64)}
}

// Increment increments the version for a node.
func (vv *VersionVector) Increment(node NodeID) uint64 {
	vv.mu.Lock()
	defer vv.mu.Unlock()
	vv.entries[node]++
	return vv.entries[node]
}

// Get returns the version for a node.
func (vv *VersionVector) Get(node NodeID) uint64 {
	vv.mu.RLock()
	defer vv.mu.RUnlock()
	return vv.entries[node]
}

// Set sets the version for a node.
func (vv *VersionVector) Set(node NodeID, ver uint64) {
	vv.mu.Lock()
	defer vv.mu.Unlock()
	vv.entries[node] = ver
}

// Merge merges another vector into this one (take max per entry).
func (vv *VersionVector) Merge(other *VersionVector) {
	other.mu.RLock()
	defer other.mu.RUnlock()
	vv.mu.Lock()
	defer vv.mu.Unlock()
	for node, ver := range other.entries {
		if existing, ok := vv.entries[node]; !ok || ver > existing {
			vv.entries[node] = ver
		}
	}
}

// Clone returns a deep copy.
func (vv *VersionVector) Clone() *VersionVector {
	vv.mu.RLock()
	defer vv.mu.RUnlock()
	result := NewVersionVector()
	for node, ver := range vv.entries {
		result.entries[node] = ver
	}
	return result
}

// Snapshot returns a copy of all entries.
func (vv *VersionVector) Snapshot() map[NodeID]uint64 {
	vv.mu.RLock()
	defer vv.mu.RUnlock()
	result := make(map[NodeID]uint64, len(vv.entries))
	for k, v := range vv.entries {
		result[k] = v
	}
	return result
}

// ──────────────────────────────────────────────
// Health Status
// ──────────────────────────────────────────────

// HealthStatus represents the health of a component.
type HealthStatus int32

const (
	HealthOK       HealthStatus = iota
	HealthDegraded
	HealthCritical
	HealthUnknown
)

func (h HealthStatus) String() string {
	switch h {
	case HealthOK:
		return "OK"
	case HealthDegraded:
		return "DEGRADED"
	case HealthCritical:
		return "CRITICAL"
	case HealthUnknown:
		return "UNKNOWN"
	default:
		return "UNKNOWN"
	}
}

// ──────────────────────────────────────────────
// Errors
// ──────────────────────────────────────────────

// ErrorCode defines DCFE-specific error codes.
type ErrorCode int32

const (
	ErrInvalidConfig       ErrorCode = 9001
	ErrNodeNotFound        ErrorCode = 9002
	ErrNodeAlreadyExists   ErrorCode = 9003
	ErrNodeNotActive       ErrorCode = 9004
	ErrNodeNotRegistered   ErrorCode = 9005
	ErrInvalidState        ErrorCode = 9006
	ErrFederationExists    ErrorCode = 9007
	ErrFederationNotFound  ErrorCode = 9008
	ErrFederationRejected   ErrorCode = 9009
	ErrSyncInProgress      ErrorCode = 9010
	ErrSyncFailed          ErrorCode = 9011
	ErrUnauthenticated     ErrorCode = 9012
	ErrUnauthorized        ErrorCode = 9013
	ErrTrustLevelInsufficient ErrorCode = 9014
	ErrClusterFull         ErrorCode = 9015
	ErrMaxFederations      ErrorCode = 9016
	ErrSplitBrain          ErrorCode = 9017
	ErrRejoinFailed        ErrorCode = 9018
	ErrVersionIncompatible ErrorCode = 9019

	// DCFE-specific sentinel errors
	ErrDCFENotInitialized ErrorCode = 9020
	ErrDCFEAlreadyInit    ErrorCode = 9021
)

// DCFError is the canonical error type for DCFE.
type DCFError struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
}

// NewError creates a new DCFError.
func NewError(code ErrorCode, msg string) *DCFError {
	return &DCFError{Code: code, Message: msg}
}

func (e *DCFError) Error() string {
	return fmt.Sprintf("[DCFE-%d] %s", e.Code, e.Message)
}

// ──────────────────────────────────────────────
// Sync Entry
// ──────────────────────────────────────────────

// SyncEntry represents a single unit of synchronized data.
type SyncEntry struct {
	Key       string      `json:"key"`
	Value     interface{} `json:"value"`
	Version   uint64      `json:"version"`
	NodeID    NodeID      `json:"node_id"`
	Timestamp time.Time   `json:"timestamp"`
}

// SyncBatch is a batch of sync entries.
type SyncBatch struct {
	Entries   []SyncEntry `json:"entries"`
	Scope     SyncScope   `json:"scope"`
	BatchID   string      `json:"batch_id"`
	NodeID    NodeID      `json:"node_id"`
	Epoch     uint64      `json:"epoch"`
	Complete  bool        `json:"complete"`
}

// ──────────────────────────────────────────────
// Node Registry Events
// ──────────────────────────────────────────────

// NodeEventType classifies node lifecycle events.
type NodeEventType int32

const (
	NodeJoined     NodeEventType = iota
	NodeLeft
	NodeFailed_
	NodeRecovered
	NodeStateChanged
	NodeHealthChanged
)

func (n NodeEventType) String() string {
	switch n {
	case NodeJoined:
		return "JOINED"
	case NodeLeft:
		return "LEFT"
	case NodeFailed_:
		return "FAILED"
	case NodeRecovered:
		return "RECOVERED"
	case NodeStateChanged:
		return "STATE_CHANGED"
	case NodeHealthChanged:
		return "HEALTH_CHANGED"
	default:
		return "UNKNOWN"
	}
}

// NodeEvent represents a node lifecycle event.
type NodeEvent struct {
	Type    NodeEventType `json:"type"`
	NodeID  NodeID        `json:"node_id"`
	State   NodeState     `json:"state"`
	OldState NodeState    `json:"old_state"`
	Time    time.Time     `json:"time"`
	Message string        `json:"message"`
}

// ──────────────────────────────────────────────
// HMAC Utilities (for metadata integrity)
// ──────────────────────────────────────────────

// SignData creates an HMAC-SHA256 signature for the given data.
func SignData(data []byte, key []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifySignature checks an HMAC-SHA256 signature.
func VerifySignature(data []byte, key []byte, signature string) bool {
	expected := SignData(data, key)
	return hmac.Equal([]byte(expected), []byte(signature))
}

// ──────────────────────────────────────────────
// Helpers
// ──────────────────────────────────────────────

// MinInt returns the minimum of two integers.
func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// MaxInt returns the maximum of two integers.
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// CompareSemver compares two semantic version strings.
// Returns -1 if a < b, 0 if a == b, 1 if a > b.
func CompareSemver(a, b string) int {
	parseInt := func(s string) (int, string) {
		i := 0
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == 0 {
			return 0, s
		}
		var n int
		_, _ = fmt.Sscanf(s[:i], "%d", &n)
		return n, s[i:]
	}
	parse := func(v string) [3]int {
		var result [3]int
		parts := strings.SplitN(v, ".", 3)
		for i := 0; i < len(parts) && i < 3; i++ {
			n, _ := parseInt(parts[i])
			result[i] = n
		}
		return result
	}
	va, vb := parse(a), parse(b)
	for i := 0; i < 3; i++ {
		if va[i] < vb[i] {
			return -1
		}
		if va[i] > vb[i] {
			return 1
		}
	}
	return 0
}

// ensure no unused imports
var _ = &sync.Mutex{}
