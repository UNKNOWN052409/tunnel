# Offload transport v2

The installed commands remain `ms-offload "command"`, `ms-offload -Head "command"`, `ms-offload -NoSync "command"`, and `ms-pull -Paths relative/path -Destination new/directory`.

- The Windows process bridge passes SSH arguments without a command-shell layer and writes JSON/UTF-8 on stdin. Command text is base64 inside that JSON. No PTY or nested login-shell expansion is used.
- Sync enumerates selected source files by content hash, creates an archive, transfers it with SCP and verifies its path set, byte counts and hashes in a fresh snapshot. Each execution gets a new work directory. Deleted files cannot survive from an old run.
- `-NoSync` requires the current selected source manifest to match a previously verified v2 snapshot. It never treats a timestamp as proof of unchanged content.
- A workspace-path hash prevents same-basename project collisions. Run IDs separate concurrent executions. Local per-run receipts and head transport receipts record the execution location.
- Pull packages requested artifacts at that recorded location, including worker runs, transfers a checksum-bound ZIP with SCP, validates all members before extraction and creates a fresh destination. `-RunId` selects a retained v2 run. No native binary stream passes through PowerShell's text pipeline.
- Registered ready workers are selected using the existing cluster registry/cache. SSH host-key verification is enabled. No account, credential, daemon or cluster registry is changed.
- Head-side commands get the existing pinned Go toolchain path. `msc rs` routes to the installed Rust scheduler through a run-local shim instead of the interactive launcher. A missing native scheduler fails; it is not installed automatically.

Source selection omits Git metadata, generated/build/evidence directories, `.audit-input`, `.audit-work`, `.reality-input`, environment/settings/credential/private-key files and Windows-only binaries. Scripts that need ignored frozen inputs must restore or explicitly supply them in the remote workspace. Reparse/link source entries are rejected. This is reproducible transport, not an OS sandbox or a complete secret scanner.

Remote snapshots, run workspaces and pull archives are retained for recovery; this repair does not delete old shared remote work. Backups of replaced Windows scripts are under `artifacts/offload-repair/backup-*`. Run `tools/offload/install.ps1` from the repository to install the versioned copies after review; it makes another backup first.

## Verification

`test-offload.ps1` parses the PowerShell scripts, checks wrapper contracts, exercises adversarial UTF-8 commands through the actual native process bridge, and checks path guards. `verify-local.ps1` verifies retrieved head/worker artifact bytes and content/deletion detection. `test_remote.py` covers archive, source and command-result contracts on Linux. Real smoke runs are separate evidence; offline fixture passes do not prove SSH execution.

Native verification uses one `msc rs batch --tasks-file ... --retries 0` call after current eligible-node discovery and exact-source staging. Failed stage results are retained. A failed batch is not automatically retried.
