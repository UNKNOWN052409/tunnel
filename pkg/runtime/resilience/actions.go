package resilience

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/router"
	"github.com/fabric/fabric-runtime/pkg/runtime/scheduler"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
)

// RecoveryActionInjector exposes the recovery operations implemented by its
// components. A component reference alone does not provide a lifecycle action.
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

type recoveryActionUnsupportedError struct {
	action string
	target string
	reason string
}

func (e *recoveryActionUnsupportedError) Error() string {
	return fmt.Sprintf("%s target %q: %s: %v", e.action, e.target, e.reason, errors.ErrUnsupported)
}

func (e *recoveryActionUnsupportedError) Unwrap() error {
	return errors.ErrUnsupported
}

func unsupportedRecoveryAction(action, target, reason string) error {
	return &recoveryActionUnsupportedError{action: action, target: target, reason: reason}
}

func validateRecoveryTarget(action, target string) error {
	if strings.TrimSpace(target) == "" {
		return fmt.Errorf("%s: target must not be empty", action)
	}
	return nil
}

func (inj *RecoveryActionInjector) recoveryRouter(action, target string) (*router.RoutingEngine, error) {
	if err := validateRecoveryTarget(action, target); err != nil {
		return nil, err
	}
	if inj == nil {
		return nil, unsupportedRecoveryAction(action, target, "router not available")
	}
	inj.mu.RLock()
	rt := inj.router
	inj.mu.RUnlock()
	if rt == nil {
		return nil, unsupportedRecoveryAction(action, target, "router not available")
	}
	return rt, nil
}

// ReplaceRelay preserves the route-priority operation of this legacy API:
// currentRelayID identifies a route, and an active alternative gets priority 100.
// Success records a routing metadata update, not a live relay replacement.
func (inj *RecoveryActionInjector) ReplaceRelay(currentRelayID string) (string, error) {
	return inj.prioritizeAlternative("ReplaceRelay", currentRelayID, 100)
}

// ReplaceRoute sets an active alternative route's priority to 100. Success
// records the metadata update; it does not establish or validate a connection.
func (inj *RecoveryActionInjector) ReplaceRoute(routeID string) (string, error) {
	return inj.prioritizeAlternative("ReplaceRoute", routeID, 100)
}

func (inj *RecoveryActionInjector) prioritizeAlternative(action, target string, priority int) (string, error) {
	rt, err := inj.recoveryRouter(action, target)
	if err != nil {
		return "", err
	}
	if _, ok := rt.GetRoute(router.RouteID(target)); !ok {
		return "", fmt.Errorf("%s target %q: %w", action, target, router.ErrRouteNotFound)
	}
	routes := rt.ListRoutes(nil)
	sort.Slice(routes, func(i, j int) bool { return routes[i].ID < routes[j].ID })
	for _, r := range routes {
		if string(r.ID) == target || r.State != router.RouteActive {
			continue
		}
		if err := rt.SetRoutePriority(string(r.ID), priority); err != nil {
			return "", fmt.Errorf("%s alternative %q: %w", action, r.ID, err)
		}
		return string(r.ID), nil
	}
	return "", fmt.Errorf("%s target %q: %w", action, target, router.ErrNoRouteAvailable)
}

// Reconnect requires a connection handle, dial/authentication inputs and a
// caller context, none of which are supplied by this API.
func (inj *RecoveryActionInjector) Reconnect(target string) error {
	if err := validateRecoveryTarget("Reconnect", target); err != nil {
		return err
	}
	return unsupportedRecoveryAction("Reconnect", target, "no scoped connection reconnect operation")
}

// Restart requires an owned component lifecycle operation. The scheduler
// reference cannot restart an arbitrary named component.
func (inj *RecoveryActionInjector) Restart(component string) error {
	if err := validateRecoveryTarget("Restart", component); err != nil {
		return err
	}
	return unsupportedRecoveryAction("Restart", component, "no scoped component restart operation")
}

// ReloadPlugin reports that no plugin reload operation is wired to this API.
func (inj *RecoveryActionInjector) ReloadPlugin(name string) error {
	if err := validateRecoveryTarget("ReloadPlugin", name); err != nil {
		return err
	}
	return unsupportedRecoveryAction("ReloadPlugin", name, "no plugin reload operation")
}

// ReloadConfig reports that no configuration reload operation is wired here.
func (inj *RecoveryActionInjector) ReloadConfig() error {
	return unsupportedRecoveryAction("ReloadConfig", "", "no configuration reload operation")
}

// ReplaceTransport reports unsupported activation. Choosing a registry name
// cannot switch or authenticate an existing connection.
func (inj *RecoveryActionInjector) ReplaceTransport(currentTransport string) (string, error) {
	if err := validateRecoveryTarget("ReplaceTransport", currentTransport); err != nil {
		return "", err
	}
	return "", unsupportedRecoveryAction("ReplaceTransport", currentTransport, "no scoped transport activation operation")
}

// Fallback sets an active alternative route's priority to 50. component must
// identify a registered route; success records only the metadata update.
func (inj *RecoveryActionInjector) Fallback(component string) (string, error) {
	return inj.prioritizeAlternative("Fallback", component, 50)
}

// Isolate supports hard isolation of a registered route by blocking new route
// selections. It does not stop a component or terminate established streams.
func (inj *RecoveryActionInjector) Isolate(target string, level IsolationLevel, reason string) error {
	rt, err := inj.recoveryRouter("Isolate", target)
	if err != nil {
		return err
	}
	if level < IsolationNone || level > IsolationTerminate {
		return fmt.Errorf("Isolate target %q: invalid isolation level %d", target, level)
	}
	if level != IsolationHard {
		return unsupportedRecoveryAction("Isolate", target, "only hard route isolation is implemented")
	}
	if err := rt.BlockRoute(target); err != nil {
		return fmt.Errorf("Isolate target %q: %w", target, err)
	}
	return nil
}

// GracefulShutdown cannot drain a named component through the global scheduler.
// This API has neither a scoped lifecycle handle nor the caller's context.
func (inj *RecoveryActionInjector) GracefulShutdown(component string, timeout time.Duration) error {
	if err := validateRecoveryTarget("GracefulShutdown", component); err != nil {
		return err
	}
	if timeout <= 0 {
		return fmt.Errorf("GracefulShutdown target %q: timeout must be positive", component)
	}
	return unsupportedRecoveryAction("GracefulShutdown", component, "no scoped component drain operation")
}

// SafeTermination cannot terminate a named component through the global
// scheduler. It never stops unrelated runtime work.
func (inj *RecoveryActionInjector) SafeTermination(component string, timeout time.Duration) error {
	if err := validateRecoveryTarget("SafeTermination", component); err != nil {
		return err
	}
	if timeout <= 0 {
		return fmt.Errorf("SafeTermination target %q: timeout must be positive", component)
	}
	return unsupportedRecoveryAction("SafeTermination", component, "no scoped component termination operation")
}
