# Current audit: evidence before deletion

Date: 2026-12-08. This is a continuation against a dirty tree, not a fresh experimental baseline. Existing changes and frozen experiment inputs were preserved.

## What changed in this continuation

- [Current inventory](../tools/audit/current_inventory.py) discovers current documents, rules and skill references, including untracked files. It records raw byte sizes and SHA-256 hashes, avoids links and sensitive files, and keeps every line unit explicitly **unreviewed**. Candidate text is not permission to delete it.
- [Inventory tests](../tools/audit/test_current_inventory.py) cover new documents, Cursor rules, skill references, changed AGENTS.md, restored CLAUDE.md, deleted files, exclusions, unsafe paths and malformed manifests.
- [Current checks](../tools/audit/current_check.py) bind source, tests, tooling and policy inputs before and after a stage. Missing stages, stale source, mutations and incomplete results cannot qualify as a complete passing receipt. [Negative tests](../tools/audit/test_current_check.py) exercise these rules.
- [The existing runner](../tools/audit/run.py) checks live inventory, fingerprints the complete selected source surface instead of six production files, and invalidates old success before preflight can fail.
- [Workflow properties](../pkg/runtime/orchestration/workflow_execution_properties_test.go) add 20 gated real-scheduler cases, 80 retry-budget cases and 16 cancellation cases for historical FCTR-062/FCTR-063. A zero-timeout regression checks the configured default.
- The scheduler-backed workflow path now reuses the already-resolved node context. `SubmitAndWait` publishes the callback result through a buffered channel rather than polling unsynchronized task fields. [Completion tests](../pkg/runtime/scheduler/completion_properties_test.go) exercise result identity, join boundaries and worker progress after waiter cancellation.

These are executable assertions and source changes. Passing verification is reported separately; their existence alone is not a proof.

## Inventory and semantic coverage

The old inventory is a **frozen original-corpus inventory**, not a current completeness guarantee. Its saved figures are 49 original files, 982,204 bytes and 8,803 triage units. Only six claims had manually reviewed check mappings; regular expressions did not establish semantic classification for all claims. Existing reports claiming current AGENTS.md is 202 bytes or CLAUDE.md is absent are stale for this working tree.

A reviewed drift baseline can be written to `audit/current-inventory.json`. Until one exists, `run.py check` records a fresh scan with `baseline_present: false`; it does not claim drift validation. A new cluster scan executed successfully but was rejected as a local-tree inventory: incremental sync left deleted local documents on the remote node. Therefore no verified current local byte-count manifest is delivered by this continuation. Excluded dependency, generated artifact, evidence, private session and snapshot trees are recorded by policy; excluded contents are not audited. Installed host skills and ancestor/global instructions are outside this repository audit.

.env files, credential files, private keys, and a coding agent's settings and MCP files are outside this audit, so a prompt or model ID kept in one may not have been checked.

## Pre-registered ablation scorecard

The existing [registration](preregistered.json) remains unchanged. The real task repairs mutable API-key ownership. All conditions use identical code, model configuration, tooling and budgets; only repository text varies. The rubric allocates 12 points to automated behavior and 8 to a separate model's blinded judgment. Three valid fresh replicates are required per condition.

| Condition | Text available | Valid task replicates in saved evidence | Median / 20 |
|---|---|---:|---:|
| A | Full original repository text | 0 / 3 | Not measured |
| B | Domain-only instructions | 0 / 3 | Not measured |
| C | Minimal root instructions | 0 / 3 | Not measured |

**Prune rule:** Start with C; keep B only if its median is at least 2 points higher, then keep A only if it beats the survivor by at least 2. Incomplete or contaminated runs are inconclusive, not evidence of a tie or of failed instructions.

The later saved [validation status](../reality/final-validation.json) records HTTP401 for both worker and judge capability calls, zero completed model responses and zero valid scores. No fresh model calls were made here. **Never-opened documents, opened-versus-injected traces, and causal help/hurt effects are unknown**, not empty sets. All three registered conditions specify zero repository skills; this is not a test of installed host skills.

Static review also found that the frozen evaluator mixes candidate-added tests with controller probes. A candidate-controlled TestMain can subvert a test process. A corrected isolated/trusted-test path and acceptance by the current evidence gate are required before any retention result can justify deletion. The frozen runner was not silently rewritten, and no rubric was changed after seeing scores.

## Verification and execution limits

- One source-bound Python audit stage returned exit 0 on node-12. The command's saved output does not give a test count. Later local edits are not covered by that dispatched revision.
- Initial tool discovery failed because Go was absent from the selected node's PATH. This does not prove that no pinned Go installation exists.
- Native `msc rs status` opened an interactive cluster menu, so it was stopped. No eligible-pool discovery or native parallel batch pass is claimed. The [independent stage list](current-checks.txt) is ready for functioning batch dispatch.
- `ms-pull` could not retrieve the selected worker's Python receipt from the head. That failed transfer was not retried or re-labelled as successful evidence.
- The head-route Go verification attempt opened an interactive Python REPL instead of executing its script arguments, then disconnected with exit 255. It produced no Go test result and was not retried.
- The later node-03 text scan exited 0 but included locally deleted files such as `docs/rule.md`. Its 13,799 unreviewed-line count describes the stale remote tree and is not a current local inventory measurement. Incremental source sync must be replaced with an exact, deletion-aware snapshot for reproducible measurements.
- The separate implementation review exceeded its bounded pass and was stopped. No completed independent review verdict is claimed.
- Full build, lint, complete race/stress suites, formatting and GitHub CI must not be inferred from a property file or a historical green receipt.

[Machine status](current-status.json) records the current outcomes and unresolved targets. Any later source edit invalidates a previously source-bound full-tree conclusion by design.

## Speed, deletion and proof limits

This continuation makes no new 100x speed claim. Historical benchmark claims in [the old report](REPORT.md) concern narrow microbenchmarks and are not new measurements or whole-application results. Removing a 10ms polling loop is an implementation change, not a measured end-to-end speedup.

No additional production code was deleted for a percentage target, and no instruction text was deleted under an unrun prune rule. The requested 50% reduction is not established. Exported APIs, dynamic behavior and platform-specific contracts need evidence before removal.

The available history has only six retained commits. Existing historical finding ledgers are incomplete and some mappings are stale. The added properties cover named mechanisms, not every historical bug. Saved Z3 results cover explicit arithmetic models under stated assumptions, not a verified translation of all Go code. No claim is made to have found every implicit invariant or formally proved the implementation.
