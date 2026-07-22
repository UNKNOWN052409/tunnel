# Upgrade Guide

This guide covers upgrading Fabric Runtime between versions.

## Upgrade Process

The `UpgradeManager` in `pkg/runtime/deploy/upgrade.go` handles step-based upgrades:

### Pre-Upgrade Checks

```bash
# Verify current version
cat VERSION

# Check system health (if runtime is running)
curl http://localhost:9090/health

# Verify disk space (at least 2x current binary size)
```

### Standard Upgrade

```bash
# 1. Backup current system
fabric deploy backup --name pre-upgrade-$(cat VERSION)

# 2. Download new version
# (Place new binary or update package)

# 3. Perform dry-run upgrade
fabric deploy upgrade --dry-run --target v0.1.0-rc.2

# 4. Execute upgrade
fabric deploy upgrade --target v0.1.0-rc.2

# 5. Verify
fabric status
fabric deploy health
```

### Programmatic Upgrade

```go
import "github.com/fabric/fabric-runtime/pkg/runtime/deploy"

mgr := deploy.NewUpgradeManager()

// Create backup
backup, err := mgr.CreateBackup(context.Background(), deploy.BackupOptions{Name: "pre-upgrade"})

// Dry run
err = mgr.DryRun(context.Background(), targetVersion, deploy.DefaultUpgradePlanner())

// Execute
err = mgr.Upgrade(context.Background(), targetVersion, deploy.DefaultUpgradePlanner())

// Verify
health := mgr.Health()
```

## Upgrade Types

| Type | Description | Expected Duration |
|------|-------------|-------------------|
| Patch upgrade (0.1.0 → 0.1.1) | Bug fixes, no breaking changes | < 1 minute |
| Minor upgrade (0.1.0 → 0.2.0) | New features, backward compatible | < 5 minutes |
| Major upgrade (0.x → 1.0) | May include breaking changes | < 15 minutes |
| RC upgrade (0.1.0-rc.1 → rc.2) | Pre-release improvements | < 5 minutes |

## Rollback During Upgrade

If an upgrade step fails, the `UpgradeManager` automatically rolls back in reverse order:

```go
// Automatic rollback on failure
err = mgr.Upgrade(ctx, targetVersion, planner)
if err != nil {
    // All completed steps are automatically rolled back
    fmt.Printf("Upgrade failed: %v. System restored to previous version.\n", err)
}
```

## Channel Switching

Upgrade across channels (e.g., `stable` → `beta`) is supported but requires:

1. Full backup (enforced by `UpgradeManager`)
2. Dry-run execution
3. Explicit confirmation for downgrade across channels

## Post-Upgrade Verification

After upgrade, verify:

1. **Runtime starts**: `./fabricd --version`
2. **Config loads**: Check for config migration messages
3. **Plugins load**: `fabric plugin list`
4. **Health check**: `curl http://localhost:9090/health`
5. **Basic functionality**: Run a test workflow or connection

## Troubleshooting

| Symptom | Likely Cause | Solution |
|---------|-------------|----------|
| Config parse error | Config format changed | Run config migration tool |
| Plugin load failure | Plugin API changed | Rebuild plugins against new SDK |
| Health checks failing | Service not started | Check `fabric status` |
| Migration pending | Upgrade incomplete | Run `fabric deploy upgrade --resume` |
