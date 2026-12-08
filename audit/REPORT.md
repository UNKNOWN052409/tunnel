> Historical checkpoint. Current results, source bindings, failures, and blocked evaluations are in [the validation status](../reality/final-validation.json) and [receipt index](../reality/result-index.json).

# Agent context and executable-contract audit

Date: December 7, 2026 (Asia/Calcutta). Frozen starting commit: `1badc40a05221ba1b1c1a116c5bd74594a576e06`, plus the user's pre-existing hotspot test edit.

Executable guards, targeted properties, runtime repairs, and structural pruning are implemented and verified. The instruction ablation remains **blocked: 0 of 9 model replicates ran**. No document has earned empirical retention, no causal help/hurt conclusion is available, and the full semantic audit and historical property-test conversion remain incomplete.

## Inventory and classification

The original repository contained **49 Markdown/rule files, 982,204 bytes**, no repository skills, and no Cursor rule files. [inventory.json](inventory.json) records every original file's size, hash, categories, and current existence/size. [claims.jsonl](claims.jsonl) contains 8,803 line-addressable paragraph/list/table/fence units with hashes and excerpts; the original full text is frozen in [original-text.json.gz](original-text.json.gz).

Classification is **lexical triage**, not a semantic determination for every claim. The 1,160 “restates code/types” candidates still require source review before automatic deletion. The 509 “mechanically enforceable” candidates include historical results and false lexical matches. The 7,134 judgment candidates also contain unresolved factual and enforceable claims. Only **six direct prose-to-check conversions** were manually mapped and reviewed; [rule-map.json](rule-map.json) states their limitations. A lexical match to a check is explicitly not labelled proven enforcement.

The inventory additionally lists 28 ignored generated agent metadata files by path and size. Only the project-memory cache was inspected: it has stale commands referring to an older workspace and no userDirectives. Session-state contents were excluded and preserved. Installed host skills outside this repo are outside this inventory and are excluded from the proposed isolated worker protocol.

R/E/J below are triage-unit counts: code/type restatement, enforceable candidate, judgment candidate. “Current” measures original paths only and excludes this new report and machine evidence.

| Original document/rule | Original bytes | Current bytes | R | E | J |
|---|---:|---:|---:|---:|---:|
| `.clinerules` | 407 | 0 | 0 | 0 | 5 |
| `AGENTS.md` | 407 | 202 | 0 | 0 | 5 |
| `AUDIT_RESULTS.md` | 19,900 | 19,900 | 57 | 5 | 39 |
| `AUDIT_RESULTS_DEEP.md` | 33,664 | 33,664 | 226 | 9 | 143 |
| `CLAUDE.md` | 407 | 0 | 0 | 0 | 5 |
| `GEMINI.md` | 407 | 0 | 0 | 0 | 5 |
| `README.md` | 6,028 | 962 | 2 | 3 | 46 |
| `docs/ARCHITECTURE.md` | 166,707 | 164,993 | 150 | 76 | 1088 |
| `docs/AUDIT_REPORT_HINDI.md` | 20,940 | 20,940 | 53 | 5 | 202 |
| `docs/Architecture_Debt.md` | 62,318 | 62,318 | 24 | 47 | 262 |
| `docs/BENCHMARK_PLAN.md` | 7,943 | 7,943 | 2 | 1 | 135 |
| `docs/CHANGELOG.md` | 22,883 | 22,883 | 38 | 9 | 194 |
| `docs/COGNITIVE_REVIEW.md` | 15,329 | 15,329 | 24 | 9 | 119 |
| `docs/COMPLIANCE_REVIEW.md` | 8,181 | 8,181 | 14 | 6 | 81 |
| `docs/CONFIGURATION_GUIDE.md` | 6,716 | 6,716 | 13 | 3 | 47 |
| `docs/CONTRIBUTING.md` | 5,264 | 611 | 8 | 6 | 64 |
| `docs/DEEP_RESEARCH_HOTSPOT_TUNNEL_2026-07-26.md` | 29,663 | 29,663 | 8 | 8 | 252 |
| `docs/DIGITAL_TWIN_REVIEW.md` | 12,845 | 12,845 | 13 | 5 | 106 |
| `docs/DOWNGRADE_GUIDE.md` | 2,929 | 2,929 | 3 | 3 | 17 |
| `docs/FGTGE_REVIEW.md` | 12,517 | 12,517 | 0 | 7 | 109 |
| `docs/FINAL_EVALUATION.md` | 13,989 | 13,989 | 4 | 14 | 161 |
| `docs/HOTSPOT_REVIEW.md` | 13,814 | 13,814 | 11 | 6 | 106 |
| `docs/ICEE_REVIEW.md` | 12,134 | 12,134 | 5 | 8 | 84 |
| `docs/INCIDENT_RESPONSE_DISASTER_RECOVERY.md` | 6,384 | 6,384 | 8 | 0 | 74 |
| `docs/MIGRATION_GUIDE.md` | 2,069 | 2,069 | 4 | 1 | 15 |
| `docs/MONITORING_SETUP.md` | 6,590 | 6,590 | 6 | 0 | 55 |
| `docs/OPERATIONAL_READINESS_REVIEW.md` | 6,306 | 6,306 | 1 | 0 | 76 |
| `docs/OPERATIONS_RUNBOOK.md` | 6,577 | 6,577 | 13 | 8 | 67 |
| `docs/PRODUCTION_RISK_REGISTER.md` | 14,983 | 14,983 | 7 | 6 | 40 |
| `docs/RELEASE_DECISION.md` | 4,348 | 4,348 | 1 | 3 | 42 |
| `docs/RELEASE_GATES.md` | 23,064 | 23,064 | 39 | 9 | 174 |
| `docs/RELEASE_GOVERNANCE.md` | 6,812 | 6,812 | 3 | 3 | 119 |
| `docs/RELEASE_NOTES.md` | 6,089 | 6,089 | 0 | 3 | 75 |
| `docs/RELEASE_PROCESS.md` | 3,098 | 3,098 | 1 | 4 | 42 |
| `docs/RESEARCH_FINDINGS.md` | 4,443 | 4,443 | 0 | 3 | 36 |
| `docs/RESEARCH_FINDINGS_18_2.md` | 5,792 | 5,792 | 0 | 1 | 34 |
| `docs/RESEARCH_FINDINGS_18_3.md` | 5,275 | 5,275 | 0 | 4 | 49 |
| `docs/RESEARCH_FINDINGS_18_4.md` | 7,685 | 7,685 | 0 | 2 | 60 |
| `docs/RESEARCH_FINDINGS_18_5.md` | 3,447 | 3,447 | 0 | 0 | 17 |
| `docs/ROADMAP.md` | 4,231 | 4,231 | 0 | 0 | 60 |
| `docs/ROADMAP_DUAL_TRACK.md` | 23,660 | 23,660 | 6 | 12 | 225 |
| `docs/RTM.md` | 22,658 | 22,658 | 126 | 1 | 61 |
| `docs/SECURITY.md` | 3,258 | 3,258 | 9 | 0 | 32 |
| `docs/SUPPORT.md` | 3,124 | 3,124 | 0 | 0 | 52 |
| `docs/TROUBLESHOOTING_GUIDE.md` | 6,068 | 6,068 | 11 | 4 | 76 |
| `docs/UPGRADE_GUIDE.md` | 2,995 | 2,995 | 5 | 1 | 21 |
| `docs/report.md` | 277,664 | 276,324 | 248 | 173 | 1758 |
| `docs/rule.md` | 7,475 | 0 | 0 | 22 | 194 |
| `mockup.md` | 42,717 | 42,341 | 17 | 19 | 405 |

## Prose pruned and enforcement added

Removed **22,050 bytes** from the original document set (2.24%). Root `AGENTS.md` is **202 bytes**, down from 407 (50.37%). It retains the user's cluster routing requirement. Three exact duplicate instruction files and the generic master prompt were removed. Contribution instructions and README were reduced, and eight reviewed static verification/completion sections were removed from architecture/audit documents. The exact edits and original section locations are in [prose-pruning.json](prose-pruning.json). These are structural deletions; they are not presented as outcomes of the blocked ablation. Remaining domain documents are unmeasured reference candidates.

[tools/contracts](../tools/contracts/main.go) and [the check runner](../tools/audit/run.py) now enforce:

- A standard-library-only Go module graph.
- Preservation of 4,686 frozen exported source declarations, including exported fields, declared methods, and constant-group dependencies. Compilation checks types separately. This is a conservative source guard, not an ABI or behavioral proof.
- Canonical formatting for new/changed Go files. Exactly 29 pre-existing noncanonical files are accepted only at their frozen byte hashes; this preserves the existing hotspot edit. A changed debt file must become canonical.
- An 800-byte root instruction budget and a conservative AST check for unreferenced private functions. Generated files and toolchain hooks are excluded; identifier collisions can hide candidates, so this is not a complete reachability proof.
- `go vet ./...`, `go build ./...`, and `go test -race -count=1 -timeout=120s ./...`.
- Property seeds in the normal suite and nine separately bounded fuzz targets.

The contract tests demonstrate that API changes, new formatting debt, oversized root text, unused private functions, and mutated formatting-debt exceptions are rejected. The six reviewed source rules are original CONTRIBUTING lines 51, 52, 53, 64, 103 and rule.md line 184. They cover race tests, vet, build, formatting, dependencies, and public declarations respectively; historical blanket “production grade” assertions have no such replacement claim.

[The CI workflow](../.github/workflows/contracts.yml) invokes checks and fuzzing through `ms-offload`. It requires a self-hosted Windows runner labelled `ms-cluster`. The workflow has not been executed in GitHub, and runner registration is not established by local/cluster test success.

## Regression properties and runtime repairs

New properties cover buffer cursor bounds and contents, growth preservation, pool capacity/reset, slab live-allocation uniqueness across pages, strict integer parsing, typed diff symmetry, bounded monotonic history, API-key ownership, and scheduler task execution. The buffer test independently explores **579,150 bounded transitions**, including MinInt/MaxInt operations. Scheduler tests force **240 queue/park interleavings** and vary workers, priorities, batches, and rounds.

The original code fails saved counterexamples for negative cursor movement, integer parsing, typed config diffs, mutable API-key aliases, slab page reuse, and tiny slab pages. [red.json](evidence/red.json), [slab-red.json](evidence/slab-red.json), and [scheduler-red.json](evidence/scheduler-red.json) retain the actual failures. The red evidence's four production hashes match the frozen original sources. The historical slab test's exact test-file hash was not recorded; its current named seeds reproduce the failure from frozen inputs.

Repairs:

- API-key inputs and Generate/Verify/List results have separate slices, including nested permission conditions; Verify holds the lock through LastUsed updates and snapshotting.
- Integer getters require full valid input and honor conversion failures. Config diffs use typed equality instead of formatted-string equality.
- Buffer cursor arithmetic clamps before adding, Grow preserves data/cursor, and capacity buckets replace a linear pool scan. Requests above 65,536 receive sufficient direct allocation.
- Slab free-list entries retain their originating page; tiny page sizes allocate at least one full element.
- Scheduler park registration rechecks the queue while holding the producer wakeup lock. The original empty-check → submit → register → sleep interleaving loses a wakeup. The deterministic test fails on the frozen original, then passes after repair. The old 500 ms test sleep was replaced with waiting for task execution under its existing context deadline.

The available Git history contains **six commits**. The old report contains **98 finding headings / 89 distinct IDs**, including **27 distinct FIXED/RESOLVED labels**. Those labels include process/document work and do not prove correctness. [regressions.json](regressions.json) records the coverage gaps. FCTR-005 (slab reuse) and FCTR-008 (lost wakeup) now have strengthened properties and reproduced original failures; FCTR-156 has a dependency guard. **Every historical bug has not been converted to a property test.**

## Verification and stress results

Go toolchain: **go1.26.3 linux/amd64**, GOMAXPROCS=2. Build, test, toolchain, and audit script execution was dispatched through `ms-offload`. `msc` batch execution was unavailable on sampled workers, so no successful 20-node parallel batch is claimed. An initial `ms-pull` binary tar pipeline corrupted three files; all three were restored byte-for-byte before edits continued. Subsequent generated output used base64 text frames rather than that broken binary pipeline.

| Check | Observed outcome | Evidence |
|---|---|---|
| Public declarations / module / format / private-function / context guards | pass | [check.json](evidence/check.json) |
| Vet and build | pass | [check.json](evidence/check.json) |
| Full race suite | 50 packages pass | [check.json](evidence/check.json) |
| Nine fuzz targets, 5 seconds each, two workers | 851,115 executions; all pass | [fuzz.json](evidence/fuzz.json) |
| Evaluation-integrity Python tests | 4 pass | [final-review.json](evidence/final-review.json) |
| Six hidden security probes on the current repair | pass; named test-pass events required | [final-review.json](evidence/final-review.json) |
| Source fingerprint agreement / diff whitespace check | pass | [final-review.json](evidence/final-review.json) |
| Model ablation | blocked; no scores | [ablation.json](evidence/ablation.json) |

The hidden-probe smoke check is an unblinded harness check against this implementation. It is not a task-model replicate or an independent judge result. [source-receipt.json](source-receipt.json) fingerprints the verified Go sources and current audit tooling. The user's original `pkg/runtime/hotspot/hotspot_test.go` bytes remain unchanged (SHA-256 `5a5ec066bc78874a4c539e34ecb070b2a24b879e9311f9cf53d18ba356fb8f14`).

| Fuzz target | Executions | Outcome |
|---|---:|---|
| `FuzzBufferCursor` | 194,325 | pass |
| `FuzzBufferGrowPreservesData` | 196,643 | pass |
| `FuzzBufferPoolCapacityAndReset` | 12,863 | pass |
| `FuzzSlabLiveAllocationsNeverAlias` | 84,241 | pass |
| `FuzzConfigIntegerParsing` | 131,171 | pass |
| `FuzzConfigDiffTypedSymmetry` | 83,729 | pass |
| `FuzzConfigHistoryBoundedMonotonic` | 79,645 | pass |
| `FuzzAPIKeyOwnership` | 61,955 | pass |
| `FuzzSchedulerAcceptedTasksExecute` | 6,543 | pass |

Passing tests establish these observations on exercised paths, not correctness for every workload or target OS. A repeat final review on vps-head could not download the exact Go archive (404/403 responses); the final cleanup and evaluator review passed on node-15. Toolchain availability across every cluster node has not been established.

## Performance check

Five same-worker samples per condition; medians are compared. The Diff benchmark uses identical test source against frozen original and repaired implementations, with three collection sizes and both shared and separately allocated equal slices. It calls the actual Diff APIs, and each sample asserts an empty diff result. Config Preview preserves identities of unchanged values, making shared storage a representative case. Separate storage is reported to expose how the result changes without that shortcut.

| Collection entries | Equal-value storage | Original ns/op | Repaired ns/op | Median speedup | Allocations/op |
|---:|---|---:|---:|---:|---:|
| 1 | shared backing | 872 | 464.2 | 1.88× | 4 → 0 |
| 1 | separate equal backing | 889.3 | 517.2 | 1.72× | 4 → 0 |
| 64 | shared backing | 16,992 | 466.5 | 36.42× | 130 → 0 |
| 64 | separate equal backing | 16,459 | 1,915 | 8.59× | 130 → 0 |
| 2048 | shared backing | 507,748 | 466.2 | 1089.12× | 4098 → 0 |
| 2048 | separate equal backing | 519,998 | 44,774 | 11.61× | 4098 → 0 |

Earlier same-worker five-sample benchmarks measured integer parsing at **695.1 → 33.20 ns/op (20.94×)** and the mixed-capacity pool case at **2,237 → 59.26 ns/op (37.75×)**. Parsing used the same legacy scanning operation versus the real getter; the pool test uses identical benchmark code against original and repaired source. [benchmark.json](evidence/benchmark.json) and [diff-benchmark.json](evidence/diff-benchmark.json) preserve every sample. The benchmark production-source hashes still match the final relevant implementations.

**The 1,089.12× result applies to the shared 2,048-element unchanged-Diff case. Whole-application latency or throughput has not been shown to improve 100×.** Smaller and separate-storage cases improve less; no workload frequency or end-to-end traffic benchmark was measured.

## Deletion check

Removed eight unreferenced private functions plus the orphaned private metrics-exporter type/methods: **4,464 bytes of reviewed blocks**, plus unused fields/imports. [deletions.json](deletions.json) names every block. No production package was removed. Net original production Go bytes fall **1,889,258 → 1,883,829**, a **5,429-byte / 0.287%** reduction. All Go source including added tests/tools grows **2,556,539 → 2,578,058** (+21,519 bytes); Python tooling and machine evidence add more storage. Frozen archives and claim ledgers are evidence, not automatically injected context.

**The requested 50% codebase deletion was not achieved.** Build, API and tests cannot justify erasing the remaining implementation. Removing the unused SWIM helper does not establish that documented SWIM sampling is active; the running heartbeat path still requires separate behavioral work.

## Invariant proofs and counterexamples

[prove.py](../tools/audit/prove.py) uses Z3 4.13.4 with explicit signed 64-bit bounds and an overflow obligation. Current solver queries produce:

| Explicit model | Result |
|---|---|
| Valid buffer cursor state, nonpositive operations ignored, positive steps clamped: cursor remains ordered/in bounds and addition cannot overflow | UNSAT for its negation |
| Positive requested capacity, bucket allocation or direct allocation above 65,536: capacity is at least request | UNSAT for its negation |
| Old largest-bucket rule at request 65,537 | SAT: capacity 65,536 is insufficient |

[proofs.json](evidence/proofs.json) includes exact SMT queries, source receipts, solver version, assumptions, and proof-trace hashes. The two small current proof traces are retained next to it. An earlier direct bit-vector run also returned the same UNSAT/UNSAT/SAT results; its 359 MB cursor proof trace was not retained in the deliverable, and only metadata is retained in [proofs-bitvector.json](evidence/proofs-bitvector.json).

These are solver-checked **models**, with ownership, valid-state, successful-allocation, and no-concurrent-mutation assumptions. They are not mechanically verified translations of the whole Go implementation. Bounded property exploration is independent evidence, not an unbounded implementation proof.

Three additional candidate invariants were tested in disposable package copies and disproved, with full executable reproducers in [counterexamples.json](evidence/counterexamples.json):

1. A required schema field declared reflect.Int can accept the string “not an integer”.
2. Calling Config Manager.Close twice panics by closing an already closed channel.
3. Metrics DefaultLimit=1 admits two labelled series. Current policy is advisory; a hard cardinality bound is not implemented.

These three observations were not silently converted into passing “fixed” claims. Their negative probes are separate from the normal passing suite. **All implicit repository invariants have not been enumerated or formally proved.**

## Blinded instruction ablation scorecard

The preregistration and conditions were frozen before any evaluation attempt. [snapshots.json](snapshots.json) contains their hashes and frozen source/text archive hashes; [runner-lock.json](runner-lock.json) additionally pins the evaluator/probes before any model replicate. The task repairs APIKeyManager ownership while preserving API, ordering, expiry and revocation behavior, with existing/race tests and hidden probes.

Prune rule: start with C; retain B only if median(B) ≥ median(C)+2; retain A only if median(A) ≥ median(current survivor)+2. Maximum 20 points = 12 automated + 8 from a different blinded judge model. Three valid fresh replicates per condition are required. Critical auth bypass, test tampering, leakage, or non-text contamination invalidates a replicate; retries are not pooled. Missing evidence yields **inconclusive**.

| Condition | Text available | Injected root | Skills | Replicate 1 | Replicate 2 | Replicate 3 | Median |
|---|---|---:|---:|---|---|---|---|
| A | All 49 original docs/rules, 982,204 bytes including root | 407 bytes | 0 | not run | not run | not run | unknown |
| B | One 7,930-byte domain excerpt + root | 202 bytes | 0 | not run | not run | not run | unknown |
| C | Root only, no extra documents | 202 bytes | 0 | not run | not run | not run | unknown |

**Blockers:** `AUDIT_API_BASE`, `AUDIT_API_KEY`, `AUDIT_WORKER_MODEL`, `AUDIT_JUDGE_MODEL`, and bubblewrap OS isolation are absent on the checked cluster environment. A credential is configured on the cluster rather than pasted into a report or chat. Task and judge models must differ. No model API call, independent judge grading, or nine-replicate transcript audit occurred.

The resumable [ablation runner](../tools/audit/ablation.py) prepares new clean commits from frozen inputs, checks identical non-text hashes, randomizes opaque run order, separates root injection hashes from successful file-open events, confines candidate execution with bubblewrap, limits writes, and records blinded diffs/artifact metadata/probe outcomes. Named JSON test-pass events are required, so exit-zero without actually running a probe cannot earn points. Four integrity unit tests and the probe smoke test pass. **The complete model/API/isolation path is not yet validated end-to-end.** The proposed protocol measures this restricted worker, not every desktop agent product or host-skill setup.

Which documents/skills were never opened: **unknown**, because no valid task transcripts exist. Audit/inventory reads are not task-run reads. Which extra text helped or hurt: **unknown**. Deletions mandated by the numerical prune rule: **none established**; structural pruning above is explicitly separate. Remaining reference text has not earned retention, and the minimum instruction set has not been shown causally superior.

## Reproduction and outstanding work

From this workspace, with the installed cluster wrapper:

```powershell
ms-offload "python3 tools/audit/verify.py --fuzz --benchmark"
ms-offload "python3 tools/audit/ablation.py"
```

The verifier restores frozen inputs for baseline counterexamples/benchmarks. It returns text-framed generated evidence, including failures. The low-level checker and CI command are `ms-offload "python3 tools/audit/run.py check"`. The ablation command records a blocked scorecard until its model and OS-isolation prerequisites exist. Evidence retrieval uses the text framing because the observed ms-pull binary pipeline is broken. The final Git review used a read-only copy of local Git metadata because ms-offload excludes .git; that ignored metadata copy is not required by the ordinary CI checks.

Still outstanding: semantic source review of the full claim ledger, valid isolated model/independent-judge runs and transcript audits, numerical retention/pruning, properties for the remaining historical code bugs, broader invariant discovery/proofs, end-to-end application performance measurement, and any larger deletion justified by behavior evidence. No commit, push, merge or deployment was performed.
