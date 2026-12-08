package distributed

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func addContainmentSyncNode(t *testing.T, registry *NodeRegistry, id NodeID, count int) {
	t.Helper()
	caps := NewCapabilitySet()
	for i := 0; i < count; i++ {
		caps.Add(Capability{Name: fmt.Sprintf("cap-%02d", i), Version: "1.0.0"})
	}
	if err := registry.Register(NewNodeInfo(id, string(id), "in-process", caps, NodeMetadata{Region: "before"})); err != nil {
		t.Fatal(err)
	}
	if err := registry.UpdateState(id, NodeActive, "test fixture"); err != nil {
		t.Fatal(err)
	}
}

func newContainmentSyncFixture(t *testing.T, id NodeID, limit, count int, transport SyncTransport) *SyncEngine {
	t.Helper()
	cfg := DefaultConfig()
	cfg.MaxSyncBatchSize = limit
	registry := NewNodeRegistry(cfg, id)
	addContainmentSyncNode(t, registry, id, count)
	state := NewClusterState("containment-test")
	state.Update(registry)
	return NewSyncEngine(registry, NewMetadataStore(), state, transport, cfg)
}

type containmentSyncSnapshot struct {
	Values   string
	Versions map[NodeID]uint64
	Count    uint64
	Last     time.Time
}

func snapshotContainmentSync(t *testing.T, engine *SyncEngine) containmentSyncSnapshot {
	t.Helper()
	nodes := engine.registry.List()
	caps := make(map[NodeID][]Capability)
	for _, node := range nodes {
		if node.Capabilities != nil {
			caps[node.ID] = node.Capabilities.List()
		}
	}
	// CapabilitySet has unexported storage, so capture its contents explicitly.
	values, err := json.Marshal(struct {
		Nodes        []*NodeInfo
		Capabilities map[NodeID][]Capability
		Metadata     map[string]MetadataEntry
		Cluster      interface{}
	}{nodes, caps, engine.metadata.Snapshot(), engine.state.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	return containmentSyncSnapshot{string(values), engine.registry.Version().Snapshot(), engine.SyncCount(), engine.LastSyncTime()}
}

func requireContainmentSyncUnchanged(t *testing.T, engine *SyncEngine, before containmentSyncSnapshot) {
	t.Helper()
	if after := snapshotContainmentSync(t, engine); !reflect.DeepEqual(before, after) {
		t.Fatalf("rejected sync changed state or success telemetry:\nbefore=%+v\nafter=%+v", before, after)
	}
}

func TestSyncGenerationEntryLimitProperties(t *testing.T) {
	for limit := 1; limit <= 8; limit++ {
		for count := 0; count <= 16; count++ {
			for _, delta := range []bool{false, true} {
				t.Run(fmt.Sprintf("limit=%d/count=%d/delta=%t", limit, count, delta), func(t *testing.T) {
					source := newContainmentSyncFixture(t, "source", limit, count, nil)
					before := snapshotContainmentSync(t, source)
					var batch *SyncBatch
					var err error
					if delta {
						batch, err = source.GenerateDeltaSync(SyncCapabilities, NewVersionVector())
					} else {
						batch, err = source.GenerateFullSync(SyncCapabilities)
					}
					if count > limit {
						if batch != nil || !errors.Is(err, errSyncBatchTooLarge) {
							t.Fatalf("overflow returned a successful prefix: batch=%v err=%v", batch, err)
						}
					} else {
						if err != nil || batch == nil {
							t.Fatalf("within-limit batch=%v err=%v", batch, err)
						}
						if !batch.Complete || len(batch.Entries) != count || batch.Scope != SyncCapabilities || batch.NodeID != "source" {
							t.Fatalf("incomplete or misidentified successful batch: %+v", batch)
						}
						want := make(map[string]Capability)
						for i := 0; i < count; i++ {
							name := fmt.Sprintf("cap-%02d", i)
							want["capability:source:"+name] = Capability{Name: name, Version: "1.0.0"}
						}
						for _, entry := range batch.Entries {
							value, ok := entry.Value.(Capability)
							expected, exists := want[entry.Key]
							if !ok || !exists || value != expected || entry.NodeID != "source" {
								t.Fatalf("unexpected or duplicated entry: %+v", entry)
							}
							delete(want, entry.Key)
						}
						if len(want) != 0 {
							t.Fatalf("missing entries: %v", want)
						}
					}
					requireContainmentSyncUnchanged(t, source, before)
				})
			}
		}
	}
}

func TestSyncRejectsInvalidEntryLimits(t *testing.T) {
	for _, limit := range []int{-1, 0} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			engine := newContainmentSyncFixture(t, "source", limit, 1, nil)
			before := snapshotContainmentSync(t, engine)
			full, fullErr := engine.GenerateFullSync(SyncCapabilities)
			delta, deltaErr := engine.GenerateDeltaSync(SyncCapabilities, NewVersionVector())
			receiveErr := engine.ReceiveSyncBatch(&SyncBatch{Complete: true})
			if full != nil || delta != nil {
				t.Fatal("invalid entry limit returned a batch")
			}
			for _, err := range []error{fullErr, deltaErr, receiveErr} {
				var configErr *DCFError
				if !errors.As(err, &configErr) || configErr.Code != ErrInvalidConfig {
					t.Fatalf("want invalid configuration error, got %v", err)
				}
			}
			requireContainmentSyncUnchanged(t, engine, before)
		})
	}
}

func TestSyncDeltaUsesEligibleEntries(t *testing.T) {
	source := newContainmentSyncFixture(t, "source", 1, 8, nil)
	before := snapshotContainmentSync(t, source)
	batch, err := source.GenerateDeltaSync(SyncCapabilities|SyncNodeMetadata, source.registry.Version())
	if err != nil || batch == nil || !batch.Complete || len(batch.Entries) != 0 {
		t.Fatalf("equal versions must allow a complete empty delta: batch=%v err=%v", batch, err)
	}
	batch, err = source.GenerateDeltaSync(SyncCapabilities, nil)
	var invalid *DCFError
	if batch != nil || !errors.As(err, &invalid) || invalid.Code != ErrInvalidState {
		t.Fatalf("nil version vector: batch=%v err=%v", batch, err)
	}
	requireContainmentSyncUnchanged(t, source, before)
}

func TestSyncCombinedScopeOverflow(t *testing.T) {
	source := newContainmentSyncFixture(t, "source", 2, 2, nil)
	for _, delta := range []bool{false, true} {
		var batch *SyncBatch
		var err error
		if delta {
			batch, err = source.GenerateDeltaSync(SyncCapabilities|SyncNodeMetadata, NewVersionVector())
		} else {
			batch, err = source.GenerateFullSync(SyncCapabilities | SyncNodeMetadata)
		}
		if batch != nil || !errors.Is(err, errSyncBatchTooLarge) {
			t.Fatalf("combined scopes exceeded total limit: delta=%t batch=%v err=%v", delta, batch, err)
		}
	}
}

func TestSyncRejectsIncompleteBeforeMutation(t *testing.T) {
	entries := []SyncEntry{
		{Key: "capability:receiver:cap-00", NodeID: "receiver", Value: Capability{Name: "cap-00", Version: "2.0.0"}},
		{Key: "metadata:receiver", NodeID: "receiver", Value: NodeMetadata{Region: "after"}},
		{Key: "cluster:state", NodeID: "receiver", Value: map[string]interface{}{"epoch": uint64(999)}},
	}
	for prefix := 0; prefix <= len(entries); prefix++ {
		t.Run(fmt.Sprintf("prefix=%d", prefix), func(t *testing.T) {
			receiver := newContainmentSyncFixture(t, "receiver", 8, 1, nil)
			if err := receiver.ReceiveSyncBatch(&SyncBatch{Complete: true}); err != nil {
				t.Fatal(err)
			}
			before := snapshotContainmentSync(t, receiver)
			err := receiver.ReceiveSyncBatch(&SyncBatch{Entries: entries[:prefix], Scope: SyncCapabilities | SyncNodeMetadata | SyncClusterState, Complete: false})
			if !errors.Is(err, errSyncBatchIncomplete) || !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("incomplete prefix must be unsupported: %v", err)
			}
			requireContainmentSyncUnchanged(t, receiver, before)
		})
	}
}

func TestSyncRejectsOversizedReceiveBeforeMutation(t *testing.T) {
	for limit := 1; limit <= 8; limit++ {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			receiver := newContainmentSyncFixture(t, "receiver", limit, 1, nil)
			entries := make([]SyncEntry, 0, limit+1)
			for i := 0; i <= limit; i++ {
				name := fmt.Sprintf("cap-%02d", i)
				entries = append(entries, SyncEntry{Key: "capability:receiver:" + name, NodeID: "receiver", Value: Capability{Name: name, Version: "2.0.0"}})
			}
			before := snapshotContainmentSync(t, receiver)
			err := receiver.ReceiveSyncBatch(&SyncBatch{Entries: entries, Complete: true})
			if !errors.Is(err, errSyncBatchTooLarge) {
				t.Fatalf("oversized receive returned %v", err)
			}
			requireContainmentSyncUnchanged(t, receiver, before)
		})
	}
}

func TestSyncWithPeerOverflowIsFailure(t *testing.T) {
	for _, delta := range []bool{false, true} {
		t.Run(fmt.Sprintf("delta=%t", delta), func(t *testing.T) {
			transport := NewInProcessSyncTransport()
			source := newContainmentSyncFixture(t, "source", 1, 2, transport)
			receiver := newContainmentSyncFixture(t, "receiver", 8, 0, transport)
			addContainmentSyncNode(t, receiver.registry, "source", 0)
			transport.Register("source", source)
			before := snapshotContainmentSync(t, receiver)
			errorsBefore := receiver.SyncErrors()
			err := receiver.SyncWithPeer("source", SyncCapabilities, delta)
			if !errors.Is(err, errSyncBatchTooLarge) {
				t.Fatalf("overflow reported as success: %v", err)
			}
			if receiver.SyncErrors() != errorsBefore+1 {
				t.Fatalf("failure count=%d, want %d", receiver.SyncErrors(), errorsBefore+1)
			}
			requireContainmentSyncUnchanged(t, receiver, before)
		})
	}
}

type containmentRecordingTransport struct {
	batch      *SyncBatch
	err        error
	fullCalls  int
	deltaCalls int
	sendCalls  int
}

func (transport *containmentRecordingTransport) RequestFullSync(NodeID, SyncScope) (*SyncBatch, error) {
	transport.fullCalls++
	return transport.batch, transport.err
}

func (transport *containmentRecordingTransport) RequestDeltaSync(NodeID, SyncScope, *VersionVector) (*SyncBatch, error) {
	transport.deltaCalls++
	return transport.batch, transport.err
}

func (transport *containmentRecordingTransport) SendSyncBatch(NodeID, *SyncBatch) error {
	transport.sendCalls++
	return transport.err
}

func TestSyncWithPeerCountsRejectedReceiveOnce(t *testing.T) {
	requestFailure := errors.New("test request failure")
	for _, test := range []struct {
		name  string
		batch *SyncBatch
		err   error
		want  error
	}{
		{"incomplete", &SyncBatch{Entries: []SyncEntry{{Key: "metadata:receiver", Value: NodeMetadata{Region: "after"}}}}, nil, errSyncBatchIncomplete},
		{"request", nil, requestFailure, requestFailure},
		{"nil_batch", nil, nil, nil},
	} {
		for _, delta := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/delta=%t", test.name, delta), func(t *testing.T) {
				transport := &containmentRecordingTransport{batch: test.batch, err: test.err}
				receiver := newContainmentSyncFixture(t, "receiver", 8, 1, transport)
				if err := receiver.ReceiveSyncBatch(&SyncBatch{Complete: true}); err != nil {
					t.Fatal(err)
				}
				before := snapshotContainmentSync(t, receiver)
				errorsBefore := receiver.SyncErrors()
				err := receiver.SyncWithPeer("source", SyncNodeMetadata, delta)
				if test.want != nil {
					if !errors.Is(err, test.want) {
						t.Fatalf("got %v, want %v", err, test.want)
					}
				} else {
					var invalid *DCFError
					if !errors.As(err, &invalid) || invalid.Code != ErrInvalidState {
						t.Fatalf("nil batch returned %v", err)
					}
				}
				if receiver.SyncErrors() != errorsBefore+1 || transport.fullCalls+transport.deltaCalls != 1 || transport.sendCalls != 0 {
					t.Fatalf("incorrect failure accounting: errors=%d transport=%+v", receiver.SyncErrors(), transport)
				}
				requireContainmentSyncUnchanged(t, receiver, before)
			})
		}
	}
}

func TestInProcessSyncAcceptedCompleteBatchCopiesState(t *testing.T) {
	for _, mode := range []string{"full", "delta", "push"} {
		t.Run(mode, func(t *testing.T) {
			transport := NewInProcessSyncTransport()
			source := newContainmentSyncFixture(t, "source", 8, 2, transport)
			if err := source.registry.UpdateMetadata("source", NodeMetadata{Region: "source-region"}); err != nil {
				t.Fatal(err)
			}
			receiver := newContainmentSyncFixture(t, "receiver", 8, 0, transport)
			addContainmentSyncNode(t, receiver.registry, "source", 0)
			transport.Register("source", source)
			transport.Register("receiver", receiver)
			scope := SyncCapabilities | SyncNodeMetadata
			var err error
			if mode == "push" {
				var batch *SyncBatch
				batch, err = source.GenerateFullSync(scope)
				if err == nil {
					err = transport.SendSyncBatch("receiver", batch)
				}
			} else {
				err = receiver.SyncWithPeer("source", scope, mode == "delta")
			}
			if err != nil {
				t.Fatal(err)
			}
			node, ok := receiver.registry.Get("source")
			if !ok || node.Capabilities == nil || node.Capabilities.Count() != 2 || node.Metadata.Region != "source-region" {
				t.Fatalf("complete in-process sync did not copy source values: %+v", node)
			}
			for i := 0; i < 2; i++ {
				name := fmt.Sprintf("cap-%02d", i)
				capability, exists := node.Capabilities.Get(name)
				if !exists || capability.Version != "1.0.0" {
					t.Fatalf("missing source capability %s: %+v", name, capability)
				}
			}
			if receiver.SyncCount() != 1 || receiver.SyncErrors() != 0 || receiver.LastSyncTime().IsZero() {
				t.Fatalf("complete sync telemetry: count=%d errors=%d last=%s", receiver.SyncCount(), receiver.SyncErrors(), receiver.LastSyncTime())
			}
		})
	}
}

func TestPeriodicSyncOverflowNeverSends(t *testing.T) {
	for _, limit := range []int{1, 8} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			transport := &containmentRecordingTransport{}
			source := newContainmentSyncFixture(t, "source", limit, 2, transport)
			addContainmentSyncNode(t, source.registry, "peer", 0)
			before := snapshotContainmentSync(t, source)
			source.performFullSync()
			wantSends, wantErrors := 1, uint64(0)
			if limit == 1 {
				wantSends, wantErrors = 0, 1
			}
			if transport.sendCalls != wantSends || source.SyncErrors() != wantErrors {
				t.Fatalf("periodic sync sends=%d errors=%d, want %d/%d", transport.sendCalls, source.SyncErrors(), wantSends, wantErrors)
			}
			requireContainmentSyncUnchanged(t, source, before)
		})
	}
}

func TestSyncClusterDeltaCannotClaimComplete(t *testing.T) {
	for _, scope := range []SyncScope{SyncClusterState, SyncCapabilities | SyncClusterState, SyncNodeMetadata | SyncClusterState, SyncCapabilities | SyncNodeMetadata | SyncClusterState} {
		for _, equalVersions := range []bool{false, true} {
			t.Run(fmt.Sprintf("scope=%d/equal_versions=%t", scope, equalVersions), func(t *testing.T) {
				source := newContainmentSyncFixture(t, "source", 8, 1, nil)
				before := snapshotContainmentSync(t, source)
				versions := NewVersionVector()
				if equalVersions {
					versions = source.registry.Version()
				}
				batch, err := source.GenerateDeltaSync(scope, versions)
				if batch != nil || !errors.Is(err, errors.ErrUnsupported) {
					t.Fatalf("unimplemented cluster delta claimed completion: batch=%v err=%v", batch, err)
				}
				requireContainmentSyncUnchanged(t, source, before)
				// A full snapshot has an implemented cluster-state entry.
				full, err := source.GenerateFullSync(scope)
				if err != nil || full == nil || !full.Complete || full.Scope != scope {
					t.Fatalf("full snapshot unavailable: batch=%v err=%v", full, err)
				}
				clusterEntries := 0
				for _, entry := range full.Entries {
					if entry.Key == "cluster:state" {
						clusterEntries++
						state, ok := entry.Value.(map[string]interface{})
						if !ok || state["name"] != "containment-test" || entry.NodeID != "source" {
							t.Fatalf("incorrect full cluster-state entry: %+v", entry)
						}
					}
				}
				if clusterEntries != 1 {
					t.Fatalf("full snapshot cluster entries=%d, want 1", clusterEntries)
				}
				requireContainmentSyncUnchanged(t, source, before)
			})
		}
	}
}
