# Release Process

This document defines the step-by-step release process for the Fabric Cognitive Transport Runtime. See [RELEASE_GOVERNANCE.md](./RELEASE_GOVERNANCE.md) for the governance model, versioning policy, and approval chain.

---

## Release Checklist

### Phase 1: Preparation (1 week before RC)

- [ ] Code freeze declared — only bug fixes, docs, release prep
- [ ] All changes reviewed and merged
- [ ] `go build ./...` clean
- [ ] `go vet ./...` clean
- [ ] `go test -count=1 -race ./pkg/runtime/...` — all packages pass
- [ ] CHANGELOG.md updated with all changes since last release
- [ ] VERSION file updated
- [ ] Release notes drafted (`RELEASE_NOTES.md`)

### Phase 2: Gate Evaluation

- [ ] Run release gate audit per RELEASE_GATES.md criteria
- [ ] Each gate assessed: PASS / CONDITIONAL PASS / FAIL
- [ ] Every FAIL gate must have a resolution plan
- [ ] Gate results recorded in release notes

### Phase 3: Approval

- [ ] Architecture lead sign-off (Architecture gate)
- [ ] Security lead sign-off (Security gate)
- [ ] Operations lead sign-off (Operational Readiness gate)
- [ ] Engineering lead final approval

### Phase 4: Release

- [ ] Git tag created: `git tag -s v<VERSION> -m "Release v<VERSION>"`
- [ ] Tag pushed: `git push origin v<VERSION>`
- [ ] Release artifacts built (binary, container image)
- [ ] Release published on GitHub/GitLab
- [ ] Release notes published

### Phase 5: Post-Release

- [ ] Code freeze lifted
- [ ] New version announced to team
- [ ] Next version iteration begins

---

## Version Bump Procedure

### Patch (0.0.x → 0.0.y)

```bash
# Current version
cat VERSION   # e.g., 0.1.0-rc.1

# Update VERSION file
echo "0.1.0-rc.2" > VERSION

# Update CHANGELOG.md with new version header
# Update RELEASE_NOTES.md

# Commit and tag
git add VERSION CHANGELOG.md RELEASE_NOTES.md
git commit -m "chore: bump version to 0.1.0-rc.2"
git tag -s v0.1.0-rc.2 -m "Release v0.1.0-rc.2"
git push origin v0.1.0-rc.2
```

### Minor (0.x.0 → 0.y.0)

Same as patch but:
- CHANGELOG.md includes all feature changes
- MIGRATION_GUIDE.md updated if behavior changes
- Upgrade/downgrade guides reviewed

### Major (x.0.0 → y.0.0)

Same as minor but:
- Full approval chain required
- Breaking changes documented in MIGRATION_GUIDE.md
- Deprecation grace period verified
- Security review completed

---

## Emergency Release

For SEV-1 incidents, skip Phase 1 and Phase 2, proceed directly to Phase 3 with single engineering lead approval. Post-mortem required within 24 hours.

See [RELEASE_GOVERNANCE.md](./RELEASE_GOVERNANCE.md) for emergency release details.

---

## Release Artifacts

| Artifact | Location | Status |
|----------|----------|--------|
| VERSION file | `./VERSION` | ✅ |
| Release notes | `./RELEASE_NOTES.md` | ✅ |
| CHANGELOG | `./CHANGELOG.md` | ✅ |
| Git tag | `v<VERSION>` | Manual |
| Binary | `./bin/fabricd` | Planned |
| CLI tool | `./bin/fabric` | Planned |
| Container image | `ghcr.io/fabric/fabric-runtime:v<VERSION>` | Planned |
| Checksums | `./checksums.txt` | Planned |
| SBOM | `./sbom.json` | Planned |
