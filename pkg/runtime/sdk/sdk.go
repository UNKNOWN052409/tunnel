// Package sdk provides the stable Plugin SDK for Fabric Runtime extension developers.
//
// The SDK is versioned independently from the runtime. Every plugin declares
// which SDK version it targets via its Manifest.APIVersion. The runtime validates
// compatibility at registration time.
//
// Plugin developers implement the plugin.Plugin interface and receive a
// sdk.Host in Init() that provides access to configuration, logging, metrics,
// health checks, permissions, capabilities, and events.
//
// Minimal plugin example:
//
//	type MyPlugin struct{}
//	func (p *MyPlugin) Manifest() plugin.Manifest {
//	    return plugin.Manifest{Name: "my-plugin", APIVersion: sdk.APIVersion}
//	}
//	func (p *MyPlugin) Init(ctx context.Context, host plugin.Host) error {
//	    sdkHost := host.(*sdk.Host)  // access SDK-specific features
//	    sdkHost.Logger().Info("plugin initialized")
//	    return nil
//	}
//	func (p *MyPlugin) Start(ctx context.Context) error { return nil }
//	func (p *MyPlugin) Stop(ctx context.Context) error  { return nil }
//	func (p *MyPlugin) Health(ctx context.Context) core.HealthStatus { return core.HealthOK }
package sdk

import (
	"context"
	"fmt"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
	"github.com/fabric/fabric-runtime/pkg/runtime/plugin"
)

// ──────────────────────────────────────────────
// SDK Version & Info
// ──────────────────────────────────────────────

const (
	// VersionMajor is the major SDK version.
	VersionMajor = 1
	// VersionMinor is the minor SDK version.
	VersionMinor = 0
	// VersionPatch is the patch SDK version.
	VersionPatch = 0
)

// Version returns the SDK version string.
func Version() string { return fmt.Sprintf("%d.%d.%d", VersionMajor, VersionMinor, VersionPatch) }

// APIVersion is the SDK API version that plugins must declare in plugin.Manifest.
const APIVersion uint64 = 1

// SDKInfo describes the SDK capabilities available to plugins.
type SDKInfo struct {
	Version          string
	APIVersion       uint64
	Features         []string
	MinRuntimeGoArch string
}

// GetSDKInfo returns metadata about the current SDK.
func GetSDKInfo() SDKInfo {
	return SDKInfo{
		Version:          Version(),
		APIVersion:       APIVersion,
		Features:         []string{"config", "logging", "metrics", "health", "permissions", "capabilities", "events"},
		MinRuntimeGoArch: "go1.26",
	}
}

// ──────────────────────────────────────────────
// Host interface — enhanced plugin host
// ──────────────────────────────────────────────

// Host extends plugin.Host with richer runtime interaction APIs.
// Plugin developers receive this as their plugin.Host in Init().
type Host struct {
	pluginName    string
	logFn         func() plugin.Logger
	configFn      func(key string) (string, error)
	metricsFn     func() MetricsProvider
	healthFn      func(name string, checkFn func(ctx context.Context) core.HealthStatus)
	permFn        func(action, resource string) error
	capFn         func(name string) bool
	eventFn       func(eventType string, data interface{})
	resourceFn    func(rtype core.ResourceType) int
	registerCapFn func(cap plugin.Capability)
	rpcFn         func() RPCHelper
}

// HostOption configures the SDK host.
type HostOption func(*Host)

// NewHost creates an SDK host wrapping runtime subsystems.
func NewHost(name string, opts ...HostOption) *Host {
	h := &Host{
		pluginName: name,
		logFn: func() plugin.Logger {
			return &noopLogger{}
		},
		configFn: func(key string) (string, error) {
			return "", fmt.Errorf("config not available")
		},
		metricsFn: func() MetricsProvider {
			return &noopMetrics{}
		},
		healthFn: func(name string, checkFn func(ctx context.Context) core.HealthStatus) {},
		permFn: func(action, resource string) error {
			return nil
		},
		capFn: func(name string) bool {
			return false
		},
		eventFn: func(eventType string, data interface{}) {},
		resourceFn: func(rtype core.ResourceType) int {
			return -1
		},
		registerCapFn: func(cap plugin.Capability) {},
		rpcFn: func() RPCHelper {
			return &noopRPCHelper{}
		},
	}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

// WithConfig sets the configuration lookup function.
func WithConfig(fn func(key string) (string, error)) HostOption {
	return func(h *Host) { h.configFn = fn }
}

// WithLogger sets the logger provider.
func WithLogger(fn func() plugin.Logger) HostOption {
	return func(h *Host) { h.logFn = fn }
}

// WithMetrics sets the metrics provider.
func WithMetrics(fn func() MetricsProvider) HostOption {
	return func(h *Host) { h.metricsFn = fn }
}

// WithHealthRegistration sets the health check registration function.
func WithHealthRegistration(fn func(name string, checkFn func(ctx context.Context) core.HealthStatus)) HostOption {
	return func(h *Host) { h.healthFn = fn }
}

// WithPermissionCheck sets the permission check function.
func WithPermissionCheck(fn func(action, resource string) error) HostOption {
	return func(h *Host) { h.permFn = fn }
}

// WithCapabilityCheck sets the capability availability check function.
func WithCapabilityCheck(fn func(name string) bool) HostOption {
	return func(h *Host) { h.capFn = fn }
}

// WithEventEmitter sets the event emission function.
func WithEventEmitter(fn func(eventType string, data interface{})) HostOption {
	return func(h *Host) { h.eventFn = fn }
}

// WithResourceLimits sets the resource limit function.
func WithResourceLimits(fn func(rtype core.ResourceType) int) HostOption {
	return func(h *Host) { h.resourceFn = fn }
}

// WithCapabilityRegistration sets the capability registration function.
func WithCapabilityRegistration(fn func(cap plugin.Capability)) HostOption {
	return func(h *Host) { h.registerCapFn = fn }
}

// WithRPCHelper sets the RPC helper.
func WithRPCHelper(fn func() RPCHelper) HostOption {
	return func(h *Host) { h.rpcFn = fn }
}

// ──────────────────────────────────────────────
// plugin.Host implementation
// ──────────────────────────────────────────────

func (h *Host) Logger() plugin.Logger { return h.logFn() }
func (h *Host) GetConfig(key string) interface{} {
	v, err := h.configFn(key)
	if err != nil {
		return nil
	}
	return v
}
func (h *Host) RegisterCapability(cap plugin.Capability)  { h.registerCapFn(cap) }
func (h *Host) ResourceLimit(rtype core.ResourceType) int { return h.resourceFn(rtype) }

// ──────────────────────────────────────────────
// SDK-specific methods (not in plugin.Host)
// ──────────────────────────────────────────────

// PluginName returns the name of this plugin.
func (h *Host) PluginName() string { return h.pluginName }

// Config returns a configuration value as string.
func (h *Host) Config(key string) (string, error) { return h.configFn(key) }

// Metrics returns the metrics provider for this plugin.
func (h *Host) Metrics() MetricsProvider { return h.metricsFn() }

// RegisterHealth registers a health check function scoped to this plugin.
func (h *Host) RegisterHealth(name string, checkFn func(ctx context.Context) core.HealthStatus) {
	h.healthFn(name, checkFn)
}

// CheckPermission checks whether the plugin has permission to perform an action on a resource.
func (h *Host) CheckPermission(action, resource string) error { return h.permFn(action, resource) }

// HasCapability checks whether a capability is available in the runtime.
func (h *Host) HasCapability(name string) bool { return h.capFn(name) }

// EmitEvent emits a plugin event through the event bus.
func (h *Host) EmitEvent(eventType string, data interface{}) { h.eventFn(eventType, data) }

// RPC returns the RPC helper for plugin-to-plugin calls.
func (h *Host) RPC() RPCHelper { return h.rpcFn() }

// ──────────────────────────────────────────────
// MetricsProvider
// ──────────────────────────────────────────────

// MetricsProvider provides metrics instrumentation for plugins.
type MetricsProvider interface {
	// Counter increments a named counter by delta.
	Counter(name string, delta int64, labels ...string)
	// Gauge sets a named gauge to a value.
	Gauge(name string, value float64, labels ...string)
	// Histogram records a duration for a named histogram.
	Histogram(name string, value time.Duration, labels ...string)
}

// RPCHelper provides plugin-to-plugin RPC invocation.
type RPCHelper interface {
	// Invoke calls a method registered by another plugin.
	Invoke(target, method string, args interface{}) (interface{}, error)
}

// ──────────────────────────────────────────────
// noop implementations
// ──────────────────────────────────────────────

type noopLogger struct{}

func (n *noopLogger) Debug(msg string, kv ...any)            {}
func (n *noopLogger) Info(msg string, kv ...any)             {}
func (n *noopLogger) Warn(msg string, err error, kv ...any)  {}
func (n *noopLogger) Error(msg string, err error, kv ...any) {}

type noopMetrics struct{}

func (n *noopMetrics) Counter(name string, delta int64, labels ...string)           {}
func (n *noopMetrics) Gauge(name string, value float64, labels ...string)           {}
func (n *noopMetrics) Histogram(name string, value time.Duration, labels ...string) {}

type noopRPCHelper struct{}

func (n *noopRPCHelper) Invoke(target, method string, args interface{}) (interface{}, error) {
	return nil, fmt.Errorf("RPC not available")
}
