# Operations Runbook

This runbook covers standard operational procedures for the Fabric Cognitive Transport Runtime.

## Table of Contents

1. [Startup](#startup)
2. [Shutdown](#shutdown)
3. [Health Monitoring](#health-monitoring)
4. [Logging](#logging)
5. [Backup & Restore](#backup--restore)
6. [Upgrade](#upgrade)
7. [Troubleshooting](#troubleshooting)
8. [Emergency Procedures](#emergency-procedures)

---

## Startup

### Normal Start

```bash
# Start with default configuration
./fabricd

# Start with config file
./fabricd --config /etc/fabric/fabric.toml

# Start with optimization engine
./fabricd -o --config fabric.toml

# Start with REST API server
./fabricd -a --config fabric.toml

# Start with debug logging
./fabricd -d
```

### Expected Startup Sequence

1. Configuration loaded (`config.NewManager`)
2. Logger initialized with configured level
3. Metrics registry and health registry created
4. Scheduler started with configured worker count
5. Event loop initialized
6. Optional subsystems initialized (router, optimizer, knowledge, resilience, orchestration, federation)
7. Observability stack initialized (diagnostics, profiler, alert manager, trace store)
8. Control plane API server started (if `-a` flag)
9. Signal handler registered (SIGINT, SIGTERM)
10. Runtime enters RUNNING phase

### Startup Health Check

```go
// Programmatic health check
runtime.Health().Get("scheduler") // Returns HealthStatus
runtime.Health().Get("runtime")   // Returns overall health
```

Expected startup time: < 1 second (no external dependencies)

## Shutdown

### Graceful Shutdown

Send SIGINT or SIGTERM to the process:

```bash
kill -INT <pid>   # Graceful shutdown
kill -TERM <pid>  # Graceful shutdown
```

### Shutdown Sequence (order defined in `api/runtime.go:Shutdown`)

1. Phase transitions to DRAINING
2. Health registry stopped
3. DCFE (federation) stopped (3s timeout)
4. SHFRE (resilience) stopped (2s timeout)
5. EOE (orchestration) stopped (2s timeout)
6. PROE (optimizer) stopped (3s timeout)
7. KPDE (knowledge) stopped (2s timeout)
8. NIRL (router) stopped (3s timeout)
9. Scheduler stopped with inflight task drain (10s timeout)
10. Phase transitions to STOPPED

### Forceful Shutdown

```bash
kill -KILL <pid>  # Immediate termination — not recommended
```

## Health Monitoring

### Health Endpoint

```bash
# If API server is enabled
curl http://localhost:9090/health
```

### Health Registry

The health registry (`observability.HealthRegistry`) monitors registered subsystems:

- **Scheduler**: Worker health, queue depth, task throughput
- **Runtime**: Overall runtime phase and subsystem status
- **Deploy**: Deployment state, backup integrity, upgrade status

### Health Status Values

| Status | Meaning | Action |
|--------|---------|--------|
| OK | Subsystem is healthy | None |
| DEGRADED | Subsystem is operating with reduced capacity | Investigate within 24 hours |
| CRITICAL | Subsystem is failing | Investigate immediately |

### Automated Alert Rules (hardcoded in `api/runtime.go`)

| Rule | Threshold | Interval | Severity |
|------|-----------|----------|----------|
| `memory_high` | Heap > 85% of Sys memory | 30s | WARNING |
| `goroutine_surge` | Goroutines > 10,000 | 30s | WARNING |
| `gc_pressure` | GC rate > 10 per 30s | 60s | WARNING |

## Logging

### Log Levels

| Level | Usage |
|-------|-------|
| DEBUG | Detailed diagnostic information |
| INFO | Normal operational messages |
| WARN | Warning conditions |
| ERROR | Error conditions that don't stop the runtime |
| FATAL | Unrecoverable errors — process will exit |

### Log Format

```
<timestamp> <level> <message> [<key>=<value> ...]
```

Example:
```
2025/01/15 10:30:00 INFO runtime initialized
2025/01/15 10:30:01 INFO fabricd started
2025/01/15 10:30:02 WARN event registration failed error="duplicate event type"
```

### Setting Debug Mode

```bash
# Command line
./fabricd -d

# Programmatic (in code, before init)
builder.WithDebug(true)
```

## Backup & Restore

### Creating Backups

The `BackupManager` supports multiple backup strategies:

```go
import "github.com/fabric/fabric-runtime/pkg/runtime/deploy"

mgr := deploy.NewBackupManager()

// Synchronous backup
backup, err := mgr.CreateBackup(ctx, deploy.BackupOptions{
    Name: "pre-upgrade-2025-01-01",
    Sync: true,
    Filters: map[string]string{
        "include": "config,data",
    },
})

// Async backup with progress
backup, err = mgr.CreateBackup(ctx, deploy.BackupOptions{
    Name: "scheduled-nightly",
    Sync: false, // async
})
```

### Restoring Backups

```go
// Restore by name
err := mgr.Restore(ctx, "pre-upgrade-2025-01-01")

// List available backups
backups := mgr.List()

// Verify backup integrity
health := mgr.Health()
```

## Upgrade

See [UPGRADE_GUIDE.md](./UPGRADE_GUIDE.md) for detailed upgrade procedures.

### Quick Upgrade

```bash
# 1. Backup
fabric deploy backup --name pre-upgrade

# 2. Dry-run
fabric deploy upgrade --dry-run --target v0.1.0-rc.2

# 3. Upgrade
fabric deploy upgrade --target v0.1.0-rc.2

# 4. Verify
fabric deploy health
```

## Troubleshooting

### Runtime Won't Start

1. Check config file: `./fabricd --config test.toml -d` (debug output shows config load errors)
2. Check port availability: `netstat -an | grep 9090`
3. Check Go version: `go version` (requires 1.26.3+)
4. Check binary integrity: `file fabricd`

### High Memory Usage

1. Check goroutine count: Look for "goroutine_surge" alert
2. Check heap profile (requires debug mode)
3. Review task queue depth: `runtime.ShardStats()`

### Plugin Load Failure

1. Check plugin compatibility: Plugin built against matching SDK version
2. Check plugin path: `fabric plugin list`
3. Check logs for plugin init errors

### Federation Issues

1. Check node status: `fabric federation status`
2. Check membership: Check SWIM protocol logs
3. Check network connectivity between nodes

## Emergency Procedures

### Emergency Shutdown

If the runtime is unresponsive:

```bash
kill -KILL <pid>  # Force kill
```

After restart, check:
1. Data integrity
2. Backup status
3. Plugin state

### Restore from Backup After Crash

```bash
# 1. Start runtime (should auto-detect crash state)
./fabricd

# 2. If auto-recovery fails, manual restore
fabric deploy backup restore --name latest-good

# 3. Verify
fabric deploy health
```

### Network Partition

If nodes lose connectivity:
1. Check network infrastructure
2. Each node continues operating independently
3. On reconnection, SWIM membership protocol handles rejoin
4. Data sync reconcilation resolves conflicts automatically
