# Fabric Runtime

A Go transport-runtime project. The daemon starts in [cmd/fabricd](cmd/fabricd/main.go); runtime construction lives in [pkg/runtime/api](pkg/runtime/api/runtime.go). The module and toolchain version are declared in [go.mod](go.mod).

Run the repository gates on the cluster:

```powershell
ms-offload "python3 tools/audit/run.py check"
ms-offload "python3 tools/audit/run.py fuzz"
```

These commands check the dependency policy, source API baseline, formatting, build, vet, regression tests, race detection and bounded fuzz properties. See [Contributing](docs/CONTRIBUTING.md) for review and disclosure procedures.

[Architecture](docs/ARCHITECTURE.md), the [risk register](docs/PRODUCTION_RISK_REGISTER.md), and [operations](docs/OPERATIONS_RUNBOOK.md) provide domain and operational reference. The [audit report](audit/REPORT.md) distinguishes measured behavior from historical completion claims and records the instruction ablation status.
