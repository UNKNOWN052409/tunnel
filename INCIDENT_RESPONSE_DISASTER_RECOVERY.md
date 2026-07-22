# Incident Response & Disaster Recovery

## Incident Severity Levels

| Severity | Description | Response Time | Examples |
|----------|-------------|---------------|----------|
| SEV-1 | Critical production outage | 15 minutes | Runtime crash, data loss, security breach |
| SEV-2 | Major functionality degraded | 1 hour | Plugin system down, federation broken |
| SEV-3 | Minor functionality impacted | 4 hours | Single transport failure, alert system degraded |
| SEV-4 | Cosmetic / non-functional | 1 business day | Documentation error, log formatting issue |

## Incident Response Process

### 1. Detection

**Automated**: Alert rules fire when thresholds are exceeded:
- Memory > 85% heap usage
- Goroutine count > 10,000
- GC rate > 10 per 30 seconds

**Manual**: Operators observe:
- Runtime crash or hang
- Connection failures
- Error logs increasing
- Health checks returning DEGRADED or CRITICAL

### 2. Triage

```bash
# Check runtime status
./fabricd --version | grep -i running

# Check health
curl http://localhost:9090/health  # if API enabled

# Check logs
tail -100 fabricd.log

# Check process
ps aux | grep fabricd

# Check resource usage
top -p $(pgrep fabricd)
```

### 3. Containment

| Incident Type | Containment Action |
|---------------|-------------------|
| Runtime crash | Restart with debug mode, capture logs |
| Plugin failure | Disable failing plugin, hot-reload |
| Memory leak | Enable GC tracing, capture heap profile |
| Network issue | Isolate affected transport, use backup transport |
| Security breach | Shutdown API server, revoke tokens |

### 4. Root Cause Analysis

Collect evidence:
- Logs from time of incident
- Health check history
- Metric snapshots (if available)
- Config changes (via config history)
- Recent upgrades or plugin changes

### 5. Recovery

See [Disaster Recovery Scenarios](#disaster-recovery-scenarios) below.

### 6. Post-Mortem

Document:
- Timeline of events
- Root cause
- Impact assessment
- Fix applied
- Preventive measures
- FCTR finding reference (if applicable)

## Incident Response Quick Reference

### SEV-1 Runtime Crash

```
1. DETECT: Runtime process exits, health checks fail
2. ASSESS: Check exit code and last log lines
3. CONTAIN: Capture core dump / crash log
4. FIX: 
   a. Review crash in debug mode
   b. If config-related: restore previous config from history
   c. If plugin-related: disable plugins, restart
   d. If scheduler-related: reduce task concurrency
5. RESTORE: 
   a. Restart runtime
   b. Restore from backup if data corruption
6. VERIFY: Health checks pass, functionality confirmed
7. DOCUMENT: FCTR finding if new issue
```

### SEV-2 Plugin System Down

```
1. DETECT: Plugin operations fail, hot-reload errors
2. ASSESS: Check plugin compatibility, SDK version
3. CONTAIN: Stop plugin loading, restart without plugins
4. FIX:
   a. Rebuild plugins against current SDK
   b. Check capability registration
5. RESTORE: Hot-reload plugins one at a time
6. VERIFY: All plugins load and function
```

### SEV-2 Federation Broken

```
1. DETECT: Node join fails, SWIM protocol errors
2. ASSESS: Check network connectivity between nodes
3. CONTAIN: Isolate affected node
4. FIX:
   a. Check TLS certificates
   b. Verify trust policy
   c. Check SWIM transport configuration
5. RESTORE: Node rejoins federation
6. VERIFY: Membership list converges
```

## Disaster Recovery Scenarios

### Scenario 1: Complete Data Loss

**RTO:** 1 hour  
**RPO:** Last backup

**Recovery Steps:**
1. Provision new instance
2. Install fabricd binary (same version as backup)
3. Restore configuration from backup
4. Restore data from latest backup
5. Verify data integrity
6. Start runtime
7. Verify health checks pass
8. Run data consistency check

### Scenario 2: Partial Data Corruption

**RTO:** 30 minutes  
**RPO:** Last backup

**Recovery Steps:**
1. Identify corrupted data scope
2. Use BackupManager partial restore
3. Verify data integrity
4. Run consistency check
5. Monitor for recurrence

### Scenario 3: Node Failure in Cluster

**RTO:** 5 minutes  
**RPO:** No data loss (distributed state)

**Recovery Steps:**
1. Other nodes detect failure via SWIM
2. New leader elected automatically
3. Failed node restarts
4. Node rejoins federation
5. Data sync reconciliation
6. System stabilizes automatically

### Scenario 4: Security Breach

**RTO:** 15 minutes  
**RPO:** N/A (security first)

**Recovery Steps:**
1. Isolate affected system from network
2. Revoke all tokens and API keys
3. Rotate all certificates
4. Review audit logs for breach scope
5. Apply security patches
6. Rebuild with new credentials
7. Rejoin federation with new identity
8. Security audit and compliance check

## Monitoring Setup

(Detailed monitoring configuration in [MONITORING_SETUP.md](./MONITORING_SETUP.md))

### Current Alert Rules (hardcoded in api/runtime.go)

| Rule | Metric | Threshold | Check Interval |
|------|--------|-----------|----------------|
| memory_high | AllocBytes / SysBytes | > 0.85 | 30s |
| goroutine_surge | Goroutines | > 10000 | 30s |
| gc_pressure | NumGC rate | > 10/30s | 60s |

### Diagnostics

```go
// Dump all diagnostic information
diag := runtime.Diagnostics()
diag.RunDiagnosis(ctx)
results := diag.Results()
```

### Profiling

```go
// Capture profile snapshot
profile := runtime.Profiler()
snapshot := profile.Snapshot()
```

## Escalation Path

```
Level 1: Operator / On-Call Engineer
    └─ Handles SEV-3, SEV-4
    └─ Escalates to Level 2 if unresolved in 1 hour

Level 2: Senior Engineer / Team Lead
    └─ Handles SEV-2
    └─ Escalates to Level 3 if unresolved in 2 hours

Level 3: Architecture Team / Maintainers
    └─ Handles SEV-1
    └─ Final escalation point

Level 4: Security Team (for security incidents only)
    └─ Handles all security-related escalations
```

## Communication Templates

### Incident Report Template

```
# Incident Report

**Date:** YYYY-MM-DD
**Severity:** SEV-X
**Duration:** HH:MM -> HH:MM
**Impact:** [description of affected users/systems]

## Timeline
- HH:MM — Detection
- HH:MM — Triage started
- HH:MM — Containment action
- HH:MM — Root cause identified
- HH:MM — Recovery started
- HH:MM — Service restored

## Root Cause
[Description]

## Resolution
[Actions taken]

## Prevention
[Measures to prevent recurrence]

## FCTR Reference
[Related finding ID, if applicable]
```
