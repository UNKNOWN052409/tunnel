package distributed

import (
	"context"
	"crypto/rand"
	"fmt"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// Federation Manager
// ──────────────────────────────────────────────

// FederationInfo holds the state of a federation connection.
type FederationInfo struct {
	ID            string          `json:"id"`
	PeerID        NodeID          `json:"peer_id"`
	PeerName      string          `json:"peer_name"`
	PeerAddr      string          `json:"peer_addr"`
	State         FederationState `json:"state"`
	TrustLevel    TrustLevel      `json:"trust_level"`
	ProtocolVer   string          `json:"protocol_ver"`
	RemoteVersion string          `json:"remote_version"`
	ConnectedAt   time.Time       `json:"connected_at"`
	LastSync      time.Time       `json:"last_sync"`
	SyncCount     uint64          `json:"sync_count"`
	Epoch         uint64          `json:"epoch"`
	StatusMsg     string          `json:"status_msg"`
}

// FederationManager manages federation connections between clusters.
type FederationManager struct {
	mu          sync.RWMutex
	federations map[string]*FederationInfo
	registry    *NodeRegistry
	trust       *TrustStore
	syncPolicy  SyncPolicy
	cfg         Config
	selfID      NodeID
	selfName    string
	events      []chan FederationEvent
	stopCh      chan struct{}

	// Transport for real network communication; nil = simulate mode for tests
	transport SyncTransport
}

// NewFederationManager creates a new federation manager.
func NewFederationManager(registry *NodeRegistry, trust *TrustStore, cfg Config) *FederationManager {
	return &FederationManager{
		federations: make(map[string]*FederationInfo),
		registry:    registry,
		trust:       trust,
		cfg:         cfg,
		selfID:      registry.SelfID(),
		events:      make([]chan FederationEvent, 0),
		stopCh:      make(chan struct{}),
	}
}

// SetTransport sets the SyncTransport for real network communication.
// When nil, federation connections will fail with an error.
func (fm *FederationManager) SetTransport(t SyncTransport) {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	fm.transport = t
}

// Initiate attempts to establish a federation with a remote peer.
func (fm *FederationManager) Initiate(peerID NodeID, peerAddr string, token string) error {
	fm.mu.Lock()
	defer fm.mu.Unlock()

	if len(fm.federations) >= fm.cfg.MaxFederations {
		return NewError(ErrMaxFederations, fmt.Sprintf("max federations (%d) reached", fm.cfg.MaxFederations))
	}

	// Check for existing federation
	for _, f := range fm.federations {
		if f.PeerID == peerID && f.State != FedFailed && f.State != FedSplit {
			return NewError(ErrFederationExists, fmt.Sprintf("federation with %s already exists (state=%s)", peerID, f.State))
		}
	}

	// Create federation entry
	fedID, err := generateFedID()
	if err != nil {
		return err
	}
	fed := &FederationInfo{
		ID:          fedID,
		PeerID:      peerID,
		PeerAddr:    peerAddr,
		State:       FedConnecting,
		ConnectedAt: time.Now(),
		Epoch:       1,
	}

	fm.federations[fedID] = fed

	// Simulate connection in background
	go fm.connectFederation(fedID, token)

	return nil
}

// Accept accepts an incoming federation request.
func (fm *FederationManager) Accept(peerID NodeID, peerName string, peerAddr string, token string) (string, error) {
	fm.mu.Lock()
	defer fm.mu.Unlock()

	if len(fm.federations) >= fm.cfg.MaxFederations {
		return "", NewError(ErrMaxFederations, fmt.Sprintf("max federations (%d) reached", fm.cfg.MaxFederations))
	}

	// Verify trust token if configured
	if fm.cfg.TrustToken != "" && token != fm.cfg.TrustToken {
		return "", NewError(ErrUnauthenticated, "invalid federation trust token")
	}

	fedID, err := generateFedID()
	if err != nil {
		return "", err
	}
	fed := &FederationInfo{
		ID:          fedID,
		PeerID:      peerID,
		PeerName:    peerName,
		PeerAddr:    peerAddr,
		State:       FedActive,
		TrustLevel:  TrustMedium,
		ConnectedAt: time.Now(),
		Epoch:       1,
	}

	fm.federations[fedID] = fed
	fm.emit(FederationEvent{
		Type:    FedEventEstablished,
		FedID:   fedID,
		PeerID:  peerID,
		Time:    time.Now(),
		Message: "federation accepted",
	})

	return fedID, nil
}

// Terminate ends a federation connection.
func (fm *FederationManager) Terminate(fedID string) error {
	fm.mu.Lock()
	defer fm.mu.Unlock()

	fed, exists := fm.federations[fedID]
	if !exists {
		return NewError(ErrFederationNotFound, fmt.Sprintf("federation %s not found", fedID))
	}

	fed.State = FedIdle
	fm.emit(FederationEvent{
		Type:    FedEventTerminated,
		FedID:   fedID,
		PeerID:  fed.PeerID,
		Time:    time.Now(),
		Message: "federation terminated",
	})

	delete(fm.federations, fedID)
	return nil
}

// Recover attempts to recover a failed or split federation.
func (fm *FederationManager) Recover(fedID string, token string) error {
	fm.mu.Lock()
	defer fm.mu.Unlock()

	fed, exists := fm.federations[fedID]
	if !exists {
		return NewError(ErrFederationNotFound, fmt.Sprintf("federation %s not found", fedID))
	}

	if fed.State != FedFailed && fed.State != FedSplit {
		return NewError(ErrInvalidState, fmt.Sprintf("cannot recover federation in state %s", fed.State))
	}

	// Attempt reconnection
	fed.State = FedConnecting
	fed.Epoch++
	fm.emit(FederationEvent{
		Type:    FedEventRecovered,
		FedID:   fedID,
		PeerID:  fed.PeerID,
		Time:    time.Now(),
		Message: "federation recovery initiated",
	})

	go fm.connectFederation(fedID, token)

	return nil
}

// List returns all federation connections.
func (fm *FederationManager) List() []*FederationInfo {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	result := make([]*FederationInfo, 0, len(fm.federations))
	for _, f := range fm.federations {
		clone := *f
		result = append(result, &clone)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result
}

// Get returns a specific federation.
func (fm *FederationManager) Get(fedID string) (*FederationInfo, bool) {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	f, ok := fm.federations[fedID]
	if !ok {
		return nil, false
	}
	clone := *f
	return &clone, true
}

// GetByPeer returns federation info for a peer.
func (fm *FederationManager) GetByPeer(peerID NodeID) (*FederationInfo, bool) {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	for _, f := range fm.federations {
		if f.PeerID == peerID {
			clone := *f
			return &clone, true
		}
	}
	return nil, false
}

// Count returns the number of active federations.
func (fm *FederationManager) Count() int {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	return len(fm.federations)
}

// SyncPolicy returns the current sync policy.
func (fm *FederationManager) SyncPolicy() SyncPolicy {
	fm.mu.RLock()
	defer fm.mu.RUnlock()
	return fm.syncPolicy
}

// SetSyncPolicy updates the sync policy.
func (fm *FederationManager) SetSyncPolicy(policy SyncPolicy) {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	fm.syncPolicy = policy
}

// Subscribe returns a channel for federation events.
func (fm *FederationManager) Subscribe(buffer int) <-chan FederationEvent {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	ch := make(chan FederationEvent, buffer)
	fm.events = append(fm.events, ch)
	return ch
}

// Stop stops the federation manager.
func (fm *FederationManager) Stop() {
	close(fm.stopCh)
}

// connectFederation establishes a federation connection.
// Uses the real transport when available; otherwise fails the connection.
func (fm *FederationManager) connectFederation(fedID string, token string) {
	// Read transport under lock
	fm.mu.RLock()
	fed, exists := fm.federations[fedID]
	transport := fm.transport
	peerAddr := ""
	peerID := NodeID("")
	if exists {
		peerAddr = fed.PeerAddr
		peerID = fed.PeerID
	}
	fm.mu.RUnlock()

	if !exists {
		return
	}

	// Real transport path: send a handshake sync batch to the peer
	if transport != nil && peerAddr != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		errCh := make(chan error, 1)
		go func() {
			// Build a simple handshake batch to announce the federation
			batch := &SyncBatch{
				Scope:   SyncCapabilities,
				BatchID: fedID,
				NodeID:  fm.selfID,
				Epoch:   1,
			}
			errCh <- transport.SendSyncBatch(peerID, batch)
		}()

		select {
		case err := <-errCh:
			if err != nil {
				// Peer not found or transport error — mark as failed unless it's a "not found"
				fm.mu.Lock()
				fed, exists = fm.federations[fedID]
				if !exists {
					fm.mu.Unlock()
					return
				}
				fed.State = FedFailed
				fed.StatusMsg = fmt.Sprintf("transport handshake failed: %v", err)
				fm.emit(FederationEvent{
					Type:    FedEventFailed,
					FedID:   fedID,
					PeerID:  fed.PeerID,
					Time:    time.Now(),
					Message: fed.StatusMsg,
				})
				fm.mu.Unlock()
				return
			}
		case <-ctx.Done():
			fm.mu.Lock()
			fed, exists = fm.federations[fedID]
			if !exists {
				fm.mu.Unlock()
				return
			}
			fed.State = FedFailed
			fed.StatusMsg = "transport handshake timed out"
			fm.emit(FederationEvent{
				Type:    FedEventFailed,
				FedID:   fedID,
				PeerID:  fed.PeerID,
				Time:    time.Now(),
				Message: fed.StatusMsg,
			})
			fm.mu.Unlock()
			return
		}
	} else {
		// No transport configured — cannot establish real federation connection
		fm.mu.Lock()
		fed, exists = fm.federations[fedID]
		if !exists {
			fm.mu.Unlock()
			return
		}
		fed.State = FedFailed
		fed.StatusMsg = "federation failed: no transport configured"
		fm.emit(FederationEvent{
			Type:    FedEventFailed,
			FedID:   fedID,
			PeerID:  fed.PeerID,
			Time:    time.Now(),
			Message: fed.StatusMsg,
		})
		fm.mu.Unlock()
		return
	}

	// Verify token if configured
	fm.mu.Lock()
	fed, exists = fm.federations[fedID]
	if !exists {
		fm.mu.Unlock()
		return
	}
	if fm.cfg.TrustToken != "" && token != fm.cfg.TrustToken {
		fed.State = FedFailed
		fed.StatusMsg = "authentication failed: invalid token"
		fm.emit(FederationEvent{
			Type:    FedEventFailed,
			FedID:   fedID,
			PeerID:  fed.PeerID,
			Time:    time.Now(),
			Message: fed.StatusMsg,
		})
		fm.mu.Unlock()
		return
	}

	fed.State = FedActive
	fed.TrustLevel = TrustMedium
	fm.emit(FederationEvent{
		Type:    FedEventEstablished,
		FedID:   fedID,
		PeerID:  fed.PeerID,
		Time:    time.Now(),
		Message: "federation established",
	})
	fm.mu.Unlock()
}

// emit sends a federation event to all subscribers.
func (fm *FederationManager) emit(event FederationEvent) {
	for _, ch := range fm.events {
		select {
		case ch <- event:
		default:
		}
	}
}

// generateFedID creates a unique federation ID.
// Returns an error if the CSPRNG fails to avoid generating predictable IDs.
func generateFedID() (string, error) {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("federation: CSPRNG failure: %w", err)
	}
	return fmt.Sprintf("fed-%x", b), nil
}

// ──────────────────────────────────────────────
// Federation Event Types
// ──────────────────────────────────────────────

// FederationEventType classifies federation events.
type FederationEventType int32

const (
	FedEventRequested FederationEventType = iota
	FedEventEstablished
	FedEventTerminated
	FedEventFailed
	FedEventRecovered
	FedEventSyncStarted
	FedEventSyncCompleted
	FedEventSyncFailed
	FedEventSplit
)

func (f FederationEventType) String() string {
	switch f {
	case FedEventRequested:
		return "REQUESTED"
	case FedEventEstablished:
		return "ESTABLISHED"
	case FedEventTerminated:
		return "TERMINATED"
	case FedEventFailed:
		return "FAILED"
	case FedEventRecovered:
		return "RECOVERED"
	case FedEventSyncStarted:
		return "SYNC_STARTED"
	case FedEventSyncCompleted:
		return "SYNC_COMPLETED"
	case FedEventSyncFailed:
		return "SYNC_FAILED"
	case FedEventSplit:
		return "SPLIT"
	default:
		return "UNKNOWN"
	}
}

// FederationEvent represents a federation lifecycle event.
type FederationEvent struct {
	Type    FederationEventType `json:"type"`
	FedID   string              `json:"fed_id"`
	PeerID  NodeID              `json:"peer_id"`
	Time    time.Time           `json:"time"`
	Message string              `json:"message"`
}

// ──────────────────────────────────────────────
// Sync Policy
// ──────────────────────────────────────────────

// SyncPolicy defines synchronization behavior for federations.
type SyncPolicy struct {
	Scope            SyncScope        `json:"scope"`
	Strategy         ConflictStrategy `json:"strategy"`
	FullSyncInterval time.Duration    `json:"full_sync_interval"`
	Enabled          bool             `json:"enabled"`
	AutoSync         bool             `json:"auto_sync"`
}

// DefaultSyncPolicy returns a default sync policy.
func DefaultSyncPolicy() SyncPolicy {
	return SyncPolicy{
		Scope:            SyncCapabilities | SyncNodeMetadata | SyncClusterState,
		Strategy:         ConflictLastWriteWins,
		FullSyncInterval: 5 * time.Minute,
		Enabled:          true,
		AutoSync:         true,
	}
}
