# Contributing

Run `ms-offload "python3 tools/audit/run.py check"` for the executable checks and `ms-offload "python3 tools/audit/run.py fuzz"` for bounded property fuzzing.

A pull request should explain the observable problem, the resulting behavior, verification, and any related FCTR finding. Changes to public contracts need maintainer review before updating the API baseline.

Report security issues through [SECURITY.md](SECURITY.md). Release decisions follow [RELEASE_GOVERNANCE.md](RELEASE_GOVERNANCE.md).

The [audit report](../audit/REPORT.md) records measured results and unresolved evidence gaps.
