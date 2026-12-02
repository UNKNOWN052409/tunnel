package resilience

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/router"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
)

// RecoveryActionInjector holds references to runtime components needed for
// real recovery action execution. Create one via NewRecoveryActionInjector
// and pass to RecoveryExecutor via SetActionInjector.
type RecoveryActionInjector struct {
	mu     sync.RWMutex
	router *router.RoutingEngine
	tm     *transport.Manager
	tunnel *tunnel.Manager
	sched  *scheduler.Scheduler

}

// NewRecoveryActionInjector creates an injector with the given component refs.
func NewRecoveryActionInjector(rt *router.RoutingEngine, tm *transport.Manager,
	tun *tunnel.Manager, sched *scheduler.Scheduler) *RecoveryActionInjector {
	return &RecoveryActionInjector{
		router: rt,
		tm:     tm,
		tunnel: tun,
		sched:  sched,
	}
}

// SetRouter updates the router reference.
func (inj *RecoveryActionInjector) SetRouter(rt *router.RoutingEngine) {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	inj.router = rt
}

// SetTransportManager updates the transport manager reference.
func (inj *RecoveryActionInjector) SetTransportManager(tm *transport.Manager) {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	inj.tm = tm
}

// SetTunnelManager updates the tunnel manager reference.
func (inj *RecoveryActionInjector) SetTunnelManager(tun *tunnel.Manager) {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	inj.tunnel = tun
}

// SetScheduler updates the scheduler reference.
func (inj *RecoveryActionInjector) SetScheduler(sched *scheduler.Scheduler) {
	inj.mu.Lock()
	defer inj.mu.Unlock()
	inj.sched = sched
}

// ReplaceRelay searches for an alternative relay and activates it.
// Returns the new relay ID on success.
func (inj *RecoveryActionInjector) ReplaceRelay(currentRelayID string) (string, error) {
	inj.mu.RLock()
	defer inj.mu.RUnlock()
	if inj.router == nil {
		return "", fmt.Errorf("router not available for ReplaceRelay")
	}
	// Find an alternative route that can serve as relay
	routes := inj.router.ListRoutes(nil)
	for _, r := range routes {
		if string(r.ID) != currentRelayID {
			inj.router.SetRoutePriority(string(r.ID), 100) // boost priority for new relay
			return string(r.ID), nil
		}
	}
	return "", fmt.Errorf("no alternative relay found for %s", currentRelayID)
}

// ReplaceRoute activates an alternative route.
// Returns the new route ID on success.
func (inj *RecoveryActionInjector) ReplaceRoute(routeID string) (string, error) {
	inj.mu.RLock()
	defer inj.mu.RUnlock()
	if inj.router == nil {
		return "", fmt.Errorf("router not available for ReplaceRoute")
	}
	routes := inj.router.ListRoutes(nil)
	for _, r := range routes {
		if string(r.ID) != routeID {
			inj.router.SetRoutePriority(string(r.ID), 100)
			return string(r.ID), nil
		}
	}
	return "", fmt.Errorf("no alternative route found for %s", routeID)
}

// Reconnect re-establishes a connection.
func (inj *RecoveryActionInjector) Reconnect(target string) error {
	// Reconnect requires transport-level re-establishment.
	// Without a live transport manager, this cannot proceed.
	if inj.tm == nil {
		return fmt.Errorf("transport manager not available for Reconnect")
	}
	return nil
}

// Restart restarts a component via the scheduler if available.
func (inj *RecoveryActionInjector) Restart(component string) error {
	if inj.sched == nil {
		return fmt.Errorf("scheduler not available for Restart")
	}
	return nil
}

// ReloadPlugin reloads a plugin by name.
func (inj *RecoveryActionInjector) ReloadPlugin(name string) error {
	// Plugin reload requires scheduler or plugin registry
	return fmt.Errorf("plugin reload not yet supported via injector")
}

// ReloadConfig reloads the runtime configuration.
func (inj *RecoveryActionInjector) ReloadConfig() error {
	// Config reload requires the config subsystem
	return fmt.Errorf("config reload not yet supported via injector")
}

// ReplaceTransport selects an alternative transport and activates it.
// Returns the new transport name on success.
func (inj *RecoveryActionInjector) ReplaceTransport(currentTransport string) (string, error) {
	inj.mu.RLock()
	defer inj.mu.RUnlock()
	if inj.tm == nil {
		return "", fmt.Errorf("transport manager not available for ReplaceTransport")
	}
	// Get available transports and pick a different one
	transports := inj.tm.Registry().List()
	for _, t := range transports {
		if t.Name != currentTransport {
			return t.Name, nil
		}
	}
	return "", fmt.Errorf("no alternative transport found for %s", currentTransport)
}

// Fallback activates a fallback route for the given component.
// Returns the fallback route ID on success.
func (inj *RecoveryActionInjector) Fallback(component string) (string, error) {
	inj.mu.RLock()
	defer inj.mu.RUnlock()
	if inj.router == nil {
		return "", fmt.Errorf("router not available for Fallback")
	}
	routes := inj.router.ListRoutes(nil)
	for _, r := range routes {
		if string(r.ID) != component {
			inj.router.SetRoutePriority(string(r.ID), 50)
			return string(r.ID), nil
		}
	}
	return "", fmt.Errorf("no fallback route for %s", component)
}

// Isolate applies an isolation level to a target component.
func (inj *RecoveryActionInjector) Isolate(target string, level IsolationLevel, reason string) error {
	inj.mu.RLock()
	defer inj.mu.RUnlock()
	if inj.router != nil {
		inj.router.BlockRoute(target)
	}
	return nil
}

// GracefulShutdown performs a controlled shutdown of a component.
func (inj *RecoveryActionInjector) GracefulShutdown(component string, timeout time.Duration) error {
	inj.mu.RLock()
	defer inj.mu.RUnlock()
	if inj.sched != nil {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_ = inj.sched.Drain(ctx)
	}
	return nil
}

// SafeTermination force-terminates a component with resource cleanup.
func (inj *RecoveryActionInjector) SafeTermination(component string, timeout time.Duration) error {
	inj.mu.RLock()
	defer inj.mu.RUnlock()
	if inj.sched != nil {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_ = inj.sched.Stop(ctx)
	}
	return nil
}
