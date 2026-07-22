# Migration Guide

This guide documents migration between versions of the Fabric Cognitive Transport Runtime.

## Current Version

**v0.1.0-rc.1** — This is the first Release Candidate. There is no migration path from pre-release development versions.

## General Migration Process

Migration is handled by the built-in `MigrationManager` in `pkg/runtime/deploy/migration.go`:

1. **Dry-run**: Always perform a dry-run first: `migrationManager.DryRun(targetVersion)`
2. **Backup**: Create a full system backup: `backupManager.CreateBackup()`
3. **Execute**: Run pending migrations: `migrationManager.ExecutePending()`
4. **Verify**: Check system health after migration
5. **Commit**: Mark migration as complete

### Migration Commands

```go
import "github.com/fabric/fabric-runtime/pkg/runtime/deploy"

mgr := deploy.NewMigrationManager()
pending, err := mgr.GetPending(currentVersion, targetVersion)
if err != nil {
    // handle error
}

// Dry run
results, err := mgr.DryRun(pending)
if err != nil {
    // handle error
}

// Execute
for _, m := range pending {
    if err := mgr.Execute(m); err != nil {
        mgr.Rollback(m)
        break
    }
}
```

## Migration Types

| Type | Description | Downtime |
|------|-------------|----------|
| Schema migration | Config format or storage schema changes | None (rolling) |
| Data migration | Internal state format changes | Minimal |
| API migration | Public API changes | None (dual-version) |

## Config Migration

The configuration system (`pkg/runtime/config/history.go`) tracks configuration changes with snapshots and diffs:

```go
cfg := config.NewManager("fabric.toml")
history := config.NewHistoryManager(cfg)
snapshot, err := history.Snapshot()
// Restore if needed
history.Restore(snapshot)
```

## Rollback

See [DOWNGRADE_GUIDE.md](./DOWNGRADE_GUIDE.md) for rollback procedures.

## Supported Migration Paths

| From | To | Supported? |
|------|----|------------|
| Any pre-0.1.0 | 0.1.0-rc.1 | ❌ Fresh install only |
| 0.1.0-rc.1 | 0.1.0-rc.2 | ✅ Planned |
| 0.1.0-rc.x | 0.1.0 | ✅ Planned |
