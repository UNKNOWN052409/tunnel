# Release Governance

This document defines the release approval process, versioning policy, and maintenance procedures for the Fabric Cognitive Transport Runtime.

---

## Release Approval Process

### Pre-Release

Before any release:

1. **Code Freeze** (1 week before RC):
   - No feature commits to main
   - Only bug fixes, documentation, and release preparation
   - All changes must be reviewed

2. **Release Gate Evaluation** (see RELEASE_GATES.md):
   - 13 gates evaluated (PASS / CONDITIONAL PASS / FAIL)
   - Every FAIL must have a resolution plan
   - Gate results recorded in release notes

3. **Release Candidate Approval**:
   - All FAIL gates resolved OR documented as known limitations
   - Risk register reviewed and accepted
   - Architecture validation complete
   - Security review complete
   - Release notes drafted

### Release Approval Chain

| Role | Responsibility |
|------|---------------|
| Release Manager | Gate evaluation coordination, release process |
| Architecture Lead | Architecture gate sign-off |
| Security Lead | Security gate sign-off |
| Operations Lead | Operational readiness sign-off |
| Engineering Lead | Final approval authority |

### Release Types

| Type | Approval | Timeline |
|------|----------|----------|
| Release Candidate (RC) | Engineering Lead + 2 leads | 2 weeks from freeze |
| Patch (0.0.x) | Single lead | 48 hours from freeze |
| Minor (0.x.0) | Engineering Lead + 2 leads | 1 week from freeze |
| Major (x.0.0) | Full approval chain | 3 weeks from freeze |
| Emergency | Engineering Lead | 4 hours |

---

## Version Policy

Fabric follows [Semantic Versioning 2.0.0](https://semver.org/).

### Schema

```
<major>.<minor>.<patch>[-<pre-release>][+<build-metadata>]
```

### Version Rules

- **MAJOR (x.0.0)**: Breaking API or behavior changes
- **MINOR (0.x.0)**: New features, backward compatible
- **PATCH (0.0.x)**: Bug fixes, no new features
- **PRE-RELEASE** (-rc.N, -beta.N, -alpha.N): Not for production use

### Pre-Release Tags

| Tag | Purpose | Stability |
|-----|---------|-----------|
| `-alpha.N` | Early testing, unstable APIs | Very low |
| `-beta.N` | Feature-complete, testing | Low |
| `-rc.N` | Release candidate | High |

### Current Version

**0.1.0-rc.1** — First Release Candidate

### Version File

The canonical version is stored in `VERSION` at the project root.

```bash
cat VERSION
# 0.1.0-rc.1
```

---

## Hotfix Policy

### Criteria for Hotfix

A hotfix is warranted when:

1. **SEV-1 or SEV-2** production incident
2. **Security vulnerability** with active exploitation
3. **Data corruption** bug affecting production
4. **Complete feature outage** with no workaround

### Hotfix Process

1. **Branch**: `hotfix/<description>` from the release tag
2. **Fix**: Minimal change addressing only the specific issue
3. **Review**: Expedited review (2 reviewers minimum)
4. **Test**: Focused testing on the fix + regression
5. **Release**: Published as patch version bump (0.1.0 → 0.1.1)
6. **Backport**: Cherry-pick to main branch

### Hotfix SLA

| Phase | Target |
|-------|--------|
| Triage | 1 hour |
| Fix development | 4 hours |
| Review | 2 hours |
| Testing | 2 hours |
| Release | 1 hour |

### Hotfix Rollback

If a hotfix introduces a regression, the rollback procedure is:

1. `git revert` the hotfix commit
2. Publish as 0.1.2 (or 0.1.1-hotfix2)
3. Investigate root cause of both original issue and regression

---

## Patch Policy

### Scope

- Bug fixes
- Security patches
- Documentation corrections
- Test improvements
- Performance optimizations

### Frequency

| Type | Frequency | Limit |
|------|-----------|-------|
| Scheduled patches | Bi-weekly | 20 patches per release |
| Security patches | As needed | Immediate release |
| Hotfix backports | As needed | Only SEV-1/SEV-2 |

### Process

1. Changes accumulated on `main`
2. Cherry-picked to release branch
3. Version bumped (patch increment)
4. Release notes updated
5. Published

---

## LTS Policy

> **Status:** NOT YET ESTABLISHED — LTS policy will be defined when the project reaches v1.0.0.

### Planned LTS Terms

| Version | Support Window | Updates |
|---------|---------------|---------|
| Latest minor | Until next minor + 3 months | Security + Bug fixes |
| Previous minor (LTS) | 12 months after next minor | Security only |
| EOL versions | No support | None |

---

## Deprecation Policy

### API Deprecation

1. **Notice**: Deprecated APIs are marked with a Go doc comment:
   ```go
   // Deprecated: Use NewFunction instead. Will be removed in v2.0.0.
   func OldFunction() {}
   ```
2. **Timeline**: 
   - Minor version: deprecation notice added
   - Next major version: API removed (if breaking)
   - Minimum 6 months between notice and removal
3. **Migration path**: Documented in release notes and migration guide

### Feature Deprecation

1. **Announcement**: Deprecation announced in release notes
2. **Grace period**: Feature remains functional for 1 minor version
3. **Removal**: Feature removed in next minor or major version
4. **Replacement**: Migration guide provided

### Config Key Deprecation

1. **Warning**: Deprecated keys produce a warning log entry
2. **Removal**: Supported for 2 minor versions after deprecation

---

## Emergency Release Process

### Triggers

- Active security exploit (SEV-1)
- Complete system outage (SEV-1)
- Data loss scenario (SEV-1)

### Process

1. **Identification**: Team identifies issue
2. **Fix**: Develop minimal fix (bypasses code freeze)
3. **Emergency Review**: Single engineering lead + security lead (for security fixes)
4. **Test**: Automated test suite + targeted manual testing
5. **Release**: Immediately published
6. **Post-Mortem**: Within 24 hours

### Communication

- Internal: Immediate Slack/email to engineering team
- External: Security advisory within 24 hours (if security-related)
- Users: Release notes published with fix

### Aftermath

1. Full root cause analysis
2. Update risk register
3. Add regression tests
4. Review emergency process for improvements

---

## Release Artifacts

### Source Package

- Git tag: `git tag v0.1.0-rc.1`
- Signed with GPG (planned)

### Binary Package (planned)

| Format | Platform |
|--------|----------|
| `.tar.gz` | Linux (amd64, arm64) |
| `.zip` | Windows (amd64, arm64) |
| `.tar.gz` | macOS (amd64, arm64) |

### Container Image (planned)

- `ghcr.io/fabric/fabric-runtime:v0.1.0-rc.1`
- Multi-arch manifest (linux/amd64, linux/arm64)

### Build Artifacts

| Artifact | Description |
|----------|-------------|
| `fabricd` | Runtime daemon binary |
| `fabric` | CLI tool binary |
| `checksums.txt` | SHA-256 checksums (planned) |
| `fabricd.sig` | GPG signature (planned) |
| `sbom.json` | Software Bill of Materials (planned) |
| `provenance.json` | SLSA provenance attestation (planned) |
