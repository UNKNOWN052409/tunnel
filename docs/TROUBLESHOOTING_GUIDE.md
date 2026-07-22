# Troubleshooting Guide

## Common Issues

### Issue 1: Runtime won't start

**Symptoms:** `./fabricd` exits immediately with error message

**Possible Causes:**

1. **Config file not found or invalid**
   - Check: `./fabricd -d` — debug mode shows config load errors
   - Fix: Create valid fabric.toml or run without config
   
2. **Port already in use**
   - Check: `netstat -an | grep :9090`
   - Fix: Change port or stop conflicting process
   
3. **Go version mismatch**
   - Check: `go version` (requires 1.26.3+)
   - Fix: Install correct Go version
   
4. **Binary architecture mismatch**
   - Check: `file fabricd`
   - Fix: Build for correct OS/arch

### Issue 2: Runtime crashes during operation

**Symptoms:** Runtime process exits, health checks fail

**Triage:**
```bash
# Check exit code
echo $?

# Review last log lines
tail -50 fabricd.log

# Run in debug mode to capture startup
./fabricd -d 2>&1 | tee debug.log
```

**Common Causes:**
1. **Plugin crash** — In-process plugin crash takes down runtime
   - Fix: Run without plugins, identify failing plugin
   
2. **Memory exhaustion** — OOM kill by kernel
   - Check: `dmesg | grep -i oom`
   - Fix: Reduce memory limits or add swap
   
3. **Stack overflow** — Infinite recursion in scheduler tasks
   - Check: Goroutine dump `kill -QUIT <pid>`
   - Fix: Review task execution chain

### Issue 3: High memory usage

**Symptoms:** Memory grows over time, system becomes slow

**Diagnosis:**
```go
// Programmatic check
snapshot := observability.CollectRuntimeMetrics()
fmt.Printf("Heap: %d / %d bytes (%.1f%%)\n", 
    snapshot.AllocBytes, snapshot.SysBytes,
    float64(snapshot.AllocBytes)/float64(snapshot.SysBytes)*100)
```

**Causes and Fixes:**

| Cause | Indicator | Fix |
|-------|-----------|-----|
| Goroutine leak | Goroutines > 10,000 | Check unbounded goroutine creation |
| Task backlog | Queue depth growing | Reduce task submission rate |
| Memory leak | Heap grows after GC cycles | Profile heap with `debug.FreeOSMemory()` |
| Large message buffers | Transport buffer sizes | Configure smaller buffer sizes |

### Issue 4: Plugins not loading

**Symptoms:** Plugin load errors, missing capabilities

**Diagnosis:**
```bash
# List plugins
fabric plugin list

# Check plugin directory
ls -la /path/to/plugins/

# Check logs for load errors
grep -i "plugin" fabricd.log
```

**Common Causes:**

1. **Incompatible SDK version** — Plugin compiled against different SDK
   - Fix: Rebuild plugin with matching `pkg/runtime/sdk` version
   
2. **Missing dependencies** — Plugin requires unregistered types
   - Fix: Register dependency plugins first
   
3. **Sandbox resource limits** — Plugin exceeds memory/goroutine limits
   - Fix: Increase sandbox limits in plugin config

### Issue 5: Federation not working

**Symptoms:** Nodes can't connect, membership list not converging

**Diagnosis:**
```go
// Check node status
dcfe := runtime.Federation()
if dcfe != nil {
    dcfe.Info()  // Node status
}
```

**Troubleshooting Steps:**

1. **Check network connectivity**
   ```bash
   ping <other-node-ip>
   telnet <other-node-ip> <swim-port>
   ```
   
2. **Check TLS certificates** (if transport security enabled)
   ```bash
   openssl s_client -connect <other-node>:<port>
   ```
   
3. **Check trust policy** — Both nodes must have matching trust policies
4. **Check firewall** — SWIM UDP port must be open
5. **Check node IDs** — Node IDs must be unique

### Issue 6: Configuration not applied

**Symptoms:** Config changes ignored, unexpected behavior

**Diagnosis:**
```go
// Check current config
cfg := runtime.Config()
snapshot := cfg.Snapshot()
if snapshot != nil {
    // Inspect config values
    val := snapshot.GetString("key", "default")
}
```

**Common Causes:**
1. **Config file location** — Wrong path or not found
2. **Config key typo** — Unknown keys silently ignored (no schema validation)
3. **Config timing** — Changes after Init() are not automatically reloaded
4. **Config format** — Must be valid TOML

### Issue 7: Security authentication failures

**Symptoms:** API requests rejected, connection refused

**Diagnosis:**
```go
// Check ZT engine status
ztCfg := security.DefaultZTEngineConfig()
zt := security.NewZTEngine(ztCfg, identities, tokens, apiKeys, accessCtrl, auditLog)
```

**Common Causes:**
1. **Expired token** — JWT TTL exceeded
2. **Invalid API key** — Key format or hashing mismatch
3. **RBAC permission denied** — User lacks required role
4. **ABAC policy rejected** — Attribute conditions not met
5. **Certificate expired** — TLS cert needs rotation

### Issue 8: Backup or restore failures

**Symptoms:** Backup takes too long, restore returns errors

**Diagnosis:**
```go
mgr := deploy.NewBackupManager()
health := mgr.Health()
stats := mgr.Diagnostics()
```

**Common Causes:**
1. **Disk space** — Backup destination full
2. **Permission** — Cannot write to backup directory
3. **Corrupt backup** — Checksum mismatch on restore
4. **Version mismatch** — Backup from different runtime version

## Diagnostic Commands Reference

```bash
# Runtime state
./fabricd --version           # Version and build info
ps aux | grep fabricd         # Process state

# Logs
tail -f fabricd.log           # Live log tail
grep -i "error\|panic" fabricd.log  # Error extraction

# Resources
top -p $(pgrep fabricd)       # CPU/Memory per process
lsof -p $(pgrep fabricd)      # Open file descriptors
netstat -an | grep fabricd    # Network connections

# Go-specific
GODEBUG=gctrace=1 ./fabricd   # GC trace
GODEBUG=schedtrace=100 ./fabricd  # Scheduler trace
```

## Collecting Diagnostic Information

When filing a bug report, include:

1. **Runtime version**: `cat VERSION`
2. **Go version**: `go version`
3. **OS/Arch**: `uname -a` (Linux/macOS) or `systeminfo` (Windows)
4. **Logs**: Last 100 lines of runtime log
5. **Config**: fabric.toml (redact secrets)
6. **Error output**: Exact error message and stack trace
7. **Steps to reproduce**: Minimal reproduction case
8. **Related FCTR finding**: If known
