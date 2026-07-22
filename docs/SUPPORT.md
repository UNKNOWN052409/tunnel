# Support Policy

## Version Support

| Version | Status | Support Level |
|---------|--------|---------------|
| 0.1.0-rc.x | Pre-release | Best effort |
| < 0.1.0 | Unsupported | None |

## Support Tiers

### Tier 1 — Community (Free)

- **Response time**: Best effort (typically 1-5 business days)
- **Scope**: General questions, usage guidance, feature requests
- **Channel**: GitHub Issues, GitHub Discussions
- **Availability**: When maintainers are available

### Tier 2 — Standard (Planned)

- **Response time**: 1 business day
- **Scope**: Bug reports, configuration assistance, upgrade guidance
- **Channel**: Email or issue tracker
- **Availability**: Business hours, UTC-8 to UTC+2

### Tier 3 — Enterprise (Planned)

- **Response time**: 4 hours (critical), 8 hours (high), 1 business day (standard)
- **Scope**: Production incidents, security vulnerabilities, SLA-bound support
- **Channel**: Dedicated support email, phone (planned)
- **Availability**: 24/7 for critical issues

## How to Get Support

### Documentation First

Before opening a support request, check:

- [ARCHITECTURE.md](./ARCHITECTURE.md) — Complete architecture reference
- [README.md](./README.md) — Quick start and build instructions
- [TROUBLESHOOTING_GUIDE.md](./TROUBLESHOOTING_GUIDE.md) — Common issues and solutions
- [CONFIGURATION_GUIDE.md](./CONFIGURATION_GUIDE.md) — Configuration reference
- [OPERATIONS_RUNBOOK.md](./OPERATIONS_RUNBOOK.md) — Operational procedures

### Filing Issues

1. **Bug reports**: Use GitHub Issues. Include:
   - FCTR version and environment
   - Steps to reproduce
   - Expected vs actual behavior
   - Logs or error output
   - Related FCTR finding ID (if known)

2. **Feature requests**: Use GitHub Discussions. Include:
   - Use case description
   - Desired behavior
   - Why existing functionality is insufficient

3. **Security vulnerabilities**: Email the security team (see [SECURITY.md](./SECURITY.md)). Do not file public issues.

## Response Times

| Issue Type | Tier 1 (Community) | Tier 2 (Standard) | Tier 3 (Enterprise) |
|------------|-------------------|-------------------|---------------------|
| Security vulnerability | N/A | 24 hours | 4 hours |
| Production outage | N/A | 24 hours | 4 hours |
| Bug report | 5 business days | 1 business day | 8 hours |
| Configuration question | 5 business days | 2 business days | 1 business day |
| Feature request | Tracked for roadmap | Tracked for roadmap | Tracked for roadmap |

## Escalation

If your issue is not resolved in the expected time:

1. Reply to the support thread requesting escalation
2. If no response in 1 additional business day, email maintainers directly
3. Enterprise customers: follow escalation path defined in contract

## Support Scope

### In Scope

- Installation and build issues
- Configuration questions
- Bug reproduction and diagnosis
- Upgrade and migration guidance
- Feature requests and roadmap discussion

### Out of Scope

- Custom development or integration
- Production environment setup
- Performance tuning guidance
- Third-party integration support
- Training and onboarding
