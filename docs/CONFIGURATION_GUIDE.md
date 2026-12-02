# Configuration Guide

This guide documents all configuration options for the Fabric Cognitive Transport Runtime.

## Configuration File Format

The runtime uses TOML configuration files. The default path is `fabric.toml` in the current working directory.

```toml
# Example fabric.toml
[runtime]
scheduler.workers = 4
task.deadline = "5m"

[transport.tcp]
keepalive = true
buffer_size = 65536

[deploy]
version = "0.1.0-rc.1"
channel = "stable"
```

## Configuration Manager

The `config.Manager` (pkg/runtime/config/config.go) loads configuration via:

- TOML file path (provided at construction)
- Typed accessors: `GetInt(key, default)`, `GetString(key, default)`, `GetDuration(key, default)`
- Snapshot-based reads: `Snapshot()` returns immutable snapshot
- History tracking: `config.HistoryManager` records config changes with diffs

```go
cfg := config.NewManager("fabric.toml")
if err := cfg.Init(); err != nil {
    // handle
}
snap := cfg.Snapshot()
workers := snap.GetInt("runtime.scheduler.workers", 0)  // 0 = GOMAXPROCS
```

> **Note:** The configuration manager does NOT currently validate schema. Unknown keys are silently ignored. Missing required keys return default values. See RELEASE_GATES.md Gate 5.

## Runtime Configuration (`[runtime]`)

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `runtime.scheduler.workers` | int | GOMAXPROCS | Worker goroutine count |
| `runtime.task.deadline` | duration | 5m | Default task timeout |
| `runtime.debug` | bool | false | Enable debug mode |

## Transport Configuration (`[transport.*]`)

### TCP

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `transport.tcp.keepalive` | bool | true | Enable TCP keepalive |
| `transport.tcp.buffer_size` | int | 65536 | Socket buffer size |
| `transport.tcp.timeout` | duration | 30s | Connection timeout |

### TLS

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `transport.tls.cert_file` | string | "" | TLS certificate path |
| `transport.tls.key_file` | string | "" | TLS key path |
| `transport.tls.ca_file` | string | "" | CA certificate path |
| `transport.tls.mutual` | bool | false | Mutual TLS authentication |
| `transport.tls.min_version` | string | "1.2" | Minimum TLS version |

### UDS (Unix Domain Socket)

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `transport.uds.path` | string | "/tmp/fabric.sock" | Socket path |
| `transport.uds.passing` | bool | false | Enable fd passing |

## Deployment Configuration (`[deploy]`)

### General

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `deploy.version` | string | "0.1.0" | Current deployment version |
| `deploy.channel` | string | "stable" | Release channel (stable/rc/beta/alpha/dev) |
| `deploy.environment` | string | "production" | Environment name |

### Config Profiles

```toml
[deploy.profiles.production]
version = "1.0.0"
channel = "stable"
config = { key = "value" }

[deploy.profiles.production.secrets]
database_url = "${env:DB_URL}"
api_key = "${file:/etc/fabric/api_key}"
```

Secret references:
- `${env:VAR_NAME}` — Resolved from environment variable at deploy-init
- `${file:/path/to/secret}` — Read from file at deploy-init

### Boot Configuration

```go
import "github.com/fabric/fabric-runtime/pkg/runtime/deploy"

env := deploy.NewEnvironmentDetector()
info := env.Detect()  // Returns EnvironmentInfo

// Bootstrap with profile
bootstrap := deploy.NewBootstrapManager()
err := bootstrap.Prepare(ctx, deploy.BootstrapConfig{
    Environment: info,
    ConfigDir: "/etc/fabric",
    DataDir: "/var/lib/fabric",
    ArtifactDir: "/opt/fabric/artifacts",
})
```

## Security Configuration

Security configuration is handled programmatically via the Zero Trust engine (`pkg/runtime/security/ztengine.go`):

```go
ztCfg := security.DefaultZTEngineConfig()
ztCfg.CacheMaxEntries = 1000
ztCfg.CacheTTL = 5 * time.Minute
zt := security.NewZTEngine(ztCfg, identities, tokens, apiKeys, accessCtrl, auditLog)
```

## Observability Configuration

### Metrics

The metrics registry collects runtime metrics internally. No exposition endpoint exists yet (known gap — see RELEASE_GATES.md Gate 7).

### Alert Thresholds (hardcoded in api/runtime.go)

| Alert | Threshold | Notes |
|-------|-----------|-------|
| Memory usage | Alloc/Sys > 85% | Currently hardcoded |
| Goroutines | > 10,000 | Currently hardcoded |
| GC rate | > 10 per 30s | Currently hardcoded |

### Logging

```go
import "github.com/fabric/fabric-runtime/pkg/runtime/observability"

// Create logger
logSink := observability.NewStreamSink(os.Stdout)
logger := observability.NewLogger("fabricd", core.LogLevelInfo, logSink)

// Set debug
logger.SetDebug(true)
```

## Plugin Configuration

Plugins are loaded programmatically via the plugin registry:

```go
registry := plugin.NewRegistry()
err := registry.LoadAll(ctx, "/path/to/plugins")
```

See `pkg/runtime/plugin/plugin.go` and `pkg/runtime/sdk/sdk.go` for plugin development.

## CLI Flags

| Flag | Description |
|------|-------------|
| `-c, --config <path>` | Config file path |
| `-d, --debug` | Enable debug logging |
| `-o, --optimize` | Enable optimization engine |
| `-a, --api` | Enable REST API server |
| `-h, --help` | Show help message |

## Complete Config Example

```toml
# fabric.toml — Full configuration example

[runtime]
scheduler.workers = 4
task.deadline = "5m"
debug = true

[transport.tcp]
keepalive = true
buffer_size = 131072
timeout = "30s"

[transport.tls]
cert_file = "/etc/fabric/certs/server.crt"
key_file = "/etc/fabric/certs/server.key"
ca_file = "/etc/fabric/certs/ca.crt"
mutual = true
min_version = "1.3"

[transport.uds]
path = "/var/run/fabric.sock"

[deploy]
version = "0.1.0-rc.1"
channel = "rc"
environment = "staging"

[deploy.profiles.staging]
version = "0.1.0-rc.1"
channel = "rc"
config = { max_connections = 100 }

[deploy.profiles.staging.secrets]
database_url = "${env:STAGING_DB_URL}"
```

## Resource Adaptive Configuration (Phase 16)

The `ResourceAdaptiveConfig` (pkg/runtime/platform/resource.go) auto-tunes resource settings:

```go
cfg := platform.DefaultResourceAdaptiveConfig()
// SysInfo is populated by platform probe
snapshot := cfg.Recompute(&platform.SysInfo{
    NumCPU: 4,
    TotalMemory: 8589934592, // 8GB
    // ...
})
```

The config adapts:
- **CPU**: GOMAXPROCS, worker pool size, scheduling yields
- **Memory**: Buffer cache sizes, TTL for cached data
- **Network**: Connection pool size, keepalive intervals
- **Storage**: I/O concurrency, sync intervals
- **Power**: Conservative settings on battery, aggressive on mains
- **Embedded/Edge**: Minimal footprint mode
