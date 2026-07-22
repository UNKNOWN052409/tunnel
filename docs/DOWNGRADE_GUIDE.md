# Downgrade Guide

This guide covers rolling back to a previous version of the Fabric Runtime.

## Downgrade Process

Downgrade is managed by the `BackupManager` restore functionality combined with the `UpgradeManager` downgrade detection.

### Prerequisites

- A full backup created before the original upgrade (`deploy.BackupManager`)
- The previous version binary or package artifact

### Downgrade Steps

```bash
# 1. List available backups
fabric deploy backup list

# 2. Initiate downgrade
fabric deploy downgrade --from v0.1.0-rc.2 --to v0.1.0-rc.1 --backup pre-upgrade-backup

# 3. Verify
fabric status
fabric deploy health
```

### Programmatic Downgrade

```go
import "github.com/fabric/fabric-runtime/pkg/runtime/deploy"

backupMgr := deploy.NewBackupManager()
upgradeMgr := deploy.NewUpgradeManager()

// Check if downgrade is allowed
allowed, reason := upgradeMgr.CanDowngrade(currentVersion, targetVersion)
if !allowed {
    log.Fatalf("Downgrade blocked: %s", reason)
}

// Restore backup
err := backupMgr.Restore(context.Background(), "pre-upgrade-backup")
if err != nil {
    // handle error
}

// Verify restore
health := backupMgr.Health()
stats := backupMgr.Diagnostics()
```

## Downgrade Rules

| Direction | Allowed? | Conditions |
|-----------|----------|------------|
| Same channel, same major (0.1.1 → 0.1.0) | ✅ Always | Backup required |
| Same channel, cross-minor (0.2.0 → 0.1.0) | ✅ Allowed | Backup + dry-run required |
| Cross-channel down (beta → stable) | ✅ Allowed | Backup + dry-run + confirm required |
| Cross-channel up (stable → beta) | ✅ Allowed | Backup + dry-run required |
| Major version down (1.x → 0.x) | ⚠️ Requires review | Must check breaking changes |

## Downgrade Risks

| Risk | Impact | Mitigation |
|------|--------|------------|
| Data format incompatibility | State corruption | Full backup before upgrade, test restore |
| Config key removal | Silent misconfiguration | Validate config against target version |
| API breakage | Plugin incompatibility | Keep multiple plugin versions during transition |
| Migration reversal | Partial state | Always run migration manager rollback first |

## Preventing Downgrade

The `UpgradeManager` blocks downgrade when:

1. **No backup exists** — systematic: `"backup required before upgrade"`
2. **Cross-channel downgrade without confirmation** — safety: `"downgrade across channels requires confirmation"`
3. **Backup validation fails** — integrity: `"backup checksum mismatch"`

## Full Rollback

For complete system rollback (binary + config + state):

```bash
# 1. Stop runtime
systemctl stop fabricd

# 2. Restore binary
cp fabricd-v0.1.0-rc.1 /usr/local/bin/fabricd

# 3. Restore configuration
fabric deploy backup restore --name full-backup-YYYYMMDD

# 4. Restore data
fabric deploy restore --name data-backup-YYYYMMDD

# 5. Start runtime
systemctl start fabricd

# 6. Verify
fabric status
```
