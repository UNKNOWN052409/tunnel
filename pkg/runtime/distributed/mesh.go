package distributed

import (
	"fmt"
	"sync"
	"time"
)

// ServiceInstance represents a registered service instance.
type ServiceInstance struct {
	ID           string            `json:"id"`
	Name         string            `json:"name"`
	Version      string            `json:"version"`
	Addr         string            `json:"addr"`
	NodeID       NodeID            `json:"node_id"`
	Capabilities []string          `json:"capabilities"`
	Metadata     map[string]string `json:"metadata"`
	Healthy      bool              `json:"healthy"`
	RegisteredAt time.Time         `json:"registered_at"`
	LastHeartbeat time.Time        `json:"last_heartbeat"`
}

// ServiceRegistry manages dynamic service registration and discovery.
// It builds on top of DCFE's CapabilityDiscovery and MetadataStore to
// provide a higher-level service abstraction for the mesh gateway.
type ServiceRegistry struct {
	mu          sync.RWMutex
	services    map[string]map[string]*ServiceInstance // name -> id -> instance
	watchers    map[string][]chan ServiceEvent         // name -> watchers
	events      *ServiceEventBus
}

// ServiceEvent describes a change to a service.
type ServiceEvent struct {
	Type     string // "registered", "updated", "removed", "health_changed"
	Instance *ServiceInstance
}

// ServiceEventBus provides non-blocking event delivery for service changes.
type ServiceEventBus struct {
	subs map[string][]chan ServiceEvent
	mu   sync.RWMutex
}

// NewServiceRegistry creates an empty service registry.
func NewServiceRegistry() *ServiceRegistry {
	return &ServiceRegistry{
		services: make(map[string]map[string]*ServiceInstance),
		watchers: make(map[string][]chan ServiceEvent),
		events:   &ServiceEventBus{subs: make(map[string][]chan ServiceEvent)},
	}
}

// Register adds a service instance.
func (sr *ServiceRegistry) Register(inst *ServiceInstance) error {
	if inst == nil || inst.Name == "" || inst.ID == "" {
		return fmt.Errorf("invalid service instance: name and id required")
	}
	if inst.RegisteredAt.IsZero() {
		inst.RegisteredAt = time.Now()
	}
	inst.LastHeartbeat = time.Now()

	sr.mu.Lock()
	if sr.services[inst.Name] == nil {
		sr.services[inst.Name] = make(map[string]*ServiceInstance)
	}
	sr.services[inst.Name][inst.ID] = inst
	sr.mu.Unlock()

	sr.emit(ServiceEvent{Type: "registered", Instance: inst})
	return nil
}

// Unregister removes a service instance.
func (sr *ServiceRegistry) Unregister(name, id string) error {
	sr.mu.Lock()
	if _, ok := sr.services[name]; !ok {
		sr.mu.Unlock()
		return fmt.Errorf("service %s not found", name)
	}
	inst, ok := sr.services[name][id]
	if !ok {
		sr.mu.Unlock()
		return fmt.Errorf("service instance %s/%s not found", name, id)
	}
	delete(sr.services[name], id)
	if len(sr.services[name]) == 0 {
		delete(sr.services, name)
	}
	sr.mu.Unlock()

	sr.emit(ServiceEvent{Type: "removed", Instance: inst})
	return nil
}

// Discover returns all instances of a service name.
func (sr *ServiceRegistry) Discover(name string) []*ServiceInstance {
	sr.mu.RLock()
	defer sr.mu.RUnlock()
	if sr.services[name] == nil {
		return nil
	}
	result := make([]*ServiceInstance, 0, len(sr.services[name]))
	for _, inst := range sr.services[name] {
		result = append(result, sr.cloneInstance(inst))
	}
	return result
}

// DiscoverAll returns all registered services grouped by name.
func (sr *ServiceRegistry) DiscoverAll() map[string][]*ServiceInstance {
	sr.mu.RLock()
	defer sr.mu.RUnlock()
	result := make(map[string][]*ServiceInstance, len(sr.services))
	for name, instances := range sr.services {
		list := make([]*ServiceInstance, 0, len(instances))
		for _, inst := range instances {
			list = append(list, sr.cloneInstance(inst))
		}
		result[name] = list
	}
	return result
}

// Subscribe returns a channel that receives events for the given service name.
// bufSize controls the buffer size (0 = unbuffered; non-blocking delivery with drop).
func (sr *ServiceRegistry) Subscribe(name string, bufSize int) <-chan ServiceEvent {
	sr.events.mu.Lock()
	defer sr.events.mu.Unlock()
	ch := make(chan ServiceEvent, bufSize)
	sr.events.subs[name] = append(sr.events.subs[name], ch)
	return ch
}

// Unsubscribe removes a watcher channel for a service name.
func (sr *ServiceRegistry) Unsubscribe(name string, ch <-chan ServiceEvent) {
	sr.events.mu.Lock()
	defer sr.events.mu.Unlock()
	subs := sr.events.subs[name]
	for i, sub := range subs {
		if sub == ch {
			sr.events.subs[name] = append(subs[:i], subs[i+1:]...)
			close(sub)
			return
		}
	}
}

// Heartbeat updates the heartbeat timestamp for a service instance.
func (sr *ServiceRegistry) Heartbeat(name, id string) error {
	sr.mu.Lock()
	defer sr.mu.Unlock()
	if sr.services[name] == nil || sr.services[name][id] == nil {
		return fmt.Errorf("service instance %s/%s not found", name, id)
	}
	sr.services[name][id].LastHeartbeat = time.Now()
	sr.services[name][id].Healthy = true
	return nil
}

// Count returns the number of registered service instances (optionally filtered by name).
func (sr *ServiceRegistry) Count(name string) int {
	sr.mu.RLock()
	defer sr.mu.RUnlock()
	if name != "" {
		if sr.services[name] == nil {
			return 0
		}
		return len(sr.services[name])
	}
	total := 0
	for _, instances := range sr.services {
		total += len(instances)
	}
	return total
}

func (sr *ServiceRegistry) emit(evt ServiceEvent) {
	sr.events.mu.RLock()
	chans := sr.events.subs[evt.Instance.Name]
	sr.events.mu.RUnlock()
	for _, ch := range chans {
		select {
		case ch <- evt:
		default:
		}
	}
}

func (sr *ServiceRegistry) cloneInstance(inst *ServiceInstance) *ServiceInstance {
	caps := make([]string, len(inst.Capabilities))
	copy(caps, inst.Capabilities)
	meta := make(map[string]string, len(inst.Metadata))
	for k, v := range inst.Metadata {
		meta[k] = v
	}
	return &ServiceInstance{
		ID:            inst.ID,
		Name:          inst.Name,
		Version:       inst.Version,
		Addr:          inst.Addr,
		NodeID:        inst.NodeID,
		Capabilities:  caps,
		Metadata:      meta,
		Healthy:       inst.Healthy,
		RegisteredAt:  inst.RegisteredAt,
		LastHeartbeat: inst.LastHeartbeat,
	}
}

// MeshGateway provides HTTP health/readiness endpoints, cluster info API,
// and service discovery for the mesh. It wraps DCFE components and the
// ServiceRegistry into a single integration point.
type MeshGateway struct {
	registry   *ServiceRegistry
	nodeReg    *NodeRegistry
	cluster    *ClusterState
	caps       *CapabilityDiscovery
}

// NewMeshGateway creates a mesh gateway wrapping DCFE components.
func NewMeshGateway(registry *ServiceRegistry, nodeReg *NodeRegistry,
	cluster *ClusterState, caps *CapabilityDiscovery) *MeshGateway {
	return &MeshGateway{
		registry: registry,
		nodeReg:  nodeReg,
		cluster:  cluster,
		caps:     caps,
	}
}

// ClusterInfo returns information about the cluster for health/status APIs.
type ClusterInfo struct {
	ClusterName    string            `json:"cluster_name"`
	NodeCount      int               `json:"node_count"`
	ActiveNodes    int               `json:"active_nodes"`
	LeaderID       string            `json:"leader_id"`
	Services       int               `json:"services"`
	ServiceInstances int             `json:"service_instances"`
	Capabilities   []string          `json:"capabilities"`
}

// Info returns cluster information.
func (mg *MeshGateway) Info() ClusterInfo {
	info := ClusterInfo{}
	if mg.cluster != nil {
		info.ClusterName = mg.cluster.Name
	}
	if mg.nodeReg != nil {
		info.NodeCount = mg.nodeReg.Count()
		info.ActiveNodes = 0
		for _, n := range mg.nodeReg.List() {
			if n.State == NodeActive {
				info.ActiveNodes++
			}
		}
	}
	if mg.registry != nil {
		all := mg.registry.DiscoverAll()
		info.Services = len(all)
		for _, instances := range all {
			info.ServiceInstances += len(instances)
		}
	}
	if mg.caps != nil {
		for _, c := range mg.caps.LocalCapabilities().List() {
			info.Capabilities = append(info.Capabilities, c.Name)
		}
	}
	return info
}

// ServiceRegistry returns the underlying service registry.
func (mg *MeshGateway) ServiceRegistry() *ServiceRegistry {
	return mg.registry
}
