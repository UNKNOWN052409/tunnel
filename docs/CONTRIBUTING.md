# Contributing to Fabric Cognitive Transport Runtime

Thank you for your interest in Fabric! This document outlines the contribution process, coding standards, and expectations.

## Code of Conduct

This project adheres to a standard code of conduct. By participating, you are expected to uphold respectful, inclusive, and professional communication.

## Getting Started

1. **Read the architecture**: Start with [ARCHITECTURE.md](./ARCHITECTURE.md) for a complete overview of all 17 phases.
2. **Understand the phase structure**: Each phase builds on previous phases. Check [CHANGELOG.md](./CHANGELOG.md) and the relevant Phase section in ARCHITECTURE.md before making changes.
3. **Check existing findings**: Review [report.md](./report.md) for known issues and [Architecture_Debt.md](./Architecture_Debt.md) for technical debt.
4. **Check the risk register**: Review [PRODUCTION_RISK_REGISTER.md](./PRODUCTION_RISK_REGISTER.md) for known risks.

## Development Process

### Branch Strategy

- `main` — Release candidate branch
- Feature branches: `feat/<description>` 
- Fix branches: `fix/<description>`
- Docs branches: `docs/<description>`

### Commit Messages

```
<type>(<scope>): <description>

[optional body]

[optional footer: FCTR-<ID>]
```

Types: `feat`, `fix`, `docs`, `refactor`, `test`, `chore`, `audit`
Scopes: package name or phase (e.g., `scheduler`, `security`, `phase16`)

Examples:
```
fix(scheduler): restore local queue fast path in currentWorker()

FCTR-002
```

```
docs(phase18): add release gates evaluation
```

### Pull Request Process

1. Ensure all tests pass: `go test -count=1 -race ./pkg/runtime/...`
2. Ensure vet is clean: `go vet ./...`
3. Ensure build is clean: `go build ./...`
4. Update relevant documentation (ARCHITECTURE.md, report.md, Architecture_Debt.md)
5. Link to relevant FCTR findings
6. Request review from maintainers

## Coding Standards

### Go Style

- Follow [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments)
- Follow [Effective Go](https://go.dev/doc/effective_go)
- Use `gofmt` (Go 1.26+ `gofmt` is always enforced)
- Maximum line length: 120 characters (soft limit)

### Package Structure

- One package, one responsibility
- Package names are lowercase, single word
- `doc.go` or first file contains `// Package` comment
- Internal implementation in unexported files

### Naming

| Element | Convention | Example |
|---------|-----------|---------|
| Packages | lowercase | `scheduler`, `security` |
| Exported types | PascalCase | `RuntimeBuilder`, `ZTEngine` |
| Unexported types | camelCase | `runtimeBuilder`, `ztEngine` |
| Exported functions | PascalCase | `NewScheduler()` |
| Unexported functions | camelCase | `currentWorker()` |
| Constants | PascalCase (exported) | `PhaseRunning`, `PriorityHigh` |
| Interfaces | method name + `er` | `HealthCheck`, `Accelerator` |
| Errors | `Err` prefix or `Error` suffix | `ErrNotInitialized`, `ConfigError` |

### Testing

- **Unit tests**: Required for all new packages and functions
- **Race detection**: All tests must pass with `-race` flag
- **Coverage**: Aim for 70%+ on new code
- **Test patterns**: Table-driven tests preferred
- **Integration tests**: Place in `pkg/runtime/tests/` (planned)

### Error Handling

- Sentinel errors for package-level error conditions
- Error wrapping with context: `fmt.Errorf("operation failed: %w", err)`
- Structured error classification via `pkg/runtime/errors/`

### No External Dependencies

Fabric uses Go standard library only. Do not add external dependencies without approval from maintainers and a documented exception.

## Adding New Features

### For New Phases

1. Discuss in an issue or design document first
2. Follow the MASTER_PROMPT.md template structure
3. Implement as a new package in `pkg/runtime/`
4. Wire into `api/runtime.go` (RuntimeBuilder + FabricRuntime)
5. Add full test coverage
6. Update ARCHITECTURE.md, report.md, Architecture_Debt.md

### For New Accelerators (Phase 16 style)

1. Implement the `Accelerator` interface (`Name()`, `Available()`, `Fallback()`, `Execute()`)
2. Provide a pure-Go software fallback
3. Register in `AccelerationManager.Register()`
4. Add unit tests
5. Update compatibility matrix

## Documentation

All documentation is in Markdown files at the project root:

- `ARCHITECTURE.md` — Complete architecture reference
- `report.md` — Comprehensive findings and audit records
- `Architecture_Debt.md` — Technical debt registry
- `README.md` — Project overview and quick start

When making changes that affect the architecture, update all three documents.

## Issue Reporting

Report issues via the repository's issue tracker with:

- Description of the issue
- Steps to reproduce
- Expected vs actual behavior
- Environment (OS, architecture, Go version)
- Relevant logs or error output
- Related FCTR finding ID (if applicable)

## Security Vulnerabilities

See [SECURITY.md](./SECURITY.md) for vulnerability reporting procedures. Do not file public issues for security vulnerabilities.

## Release Process

See [RELEASE_GOVERNANCE.md](./RELEASE_GOVERNANCE.md) for:
- Version policy (Semantic Versioning 2.0.0)
- Release approval process
- Hotfix and patch policies
- LTS and deprecation policies
- Emergency release process
