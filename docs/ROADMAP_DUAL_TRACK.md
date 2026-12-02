# Fabric Dual-Track Roadmap — Post Phase 18.5 Direction

**Date:** 2026-07-26  
**Conversation goal:** Architecture direction only — not implementation in this document’s mandate.  
**Status after 18.5:** Framework RC materials exist; product novelty and theoretical primitive are **unproven**.  
**Binding rule:** Track A ships engineering. Track B may overturn Track A’s assumptions. Neither freezes the other.

---

## 0. Uncomfortable answer first

### Is Fabric “novel level” today?

**No.**

[Certain] What exists is a **composition** of known ideas:

| Piece in Fabric | Already exists as |
|-----------------|-------------------|
| Reverse/outbound connectivity | Cloudflare Tunnel, ngrok, frp |
| Identity-aware private reachability | Tailscale mesh model |
| Session continuity across links | QUIC migration, MPTCP, mobile IP |
| Self-healing / circuit breakers | Netflix Hystrix lineage, every modern runtime |
| Policy + intent | Intent-based networking, K8s controllers |
| Adaptive profiles / “genomes” | Online control loops, SON, bandits |
| Explainable decisions | XAI + audit logs + planner traces |
| Multi-backend routing analogy | API gateways, LLM routers |

Adding engines (CCF, AHOE, Twin, ICEE, FGTGE) **increases surface area**, not theoretical novelty.

### What would make it novel?

Only if Track B finds a **primitive** such that:

1. Existing systems cannot represent it **without becoming Fabric**, and  
2. The primitive **forces** different execution semantics, and  
3. Decision Integrity (or a better invariant) is **provable**, not slogan.

Until then: aim for **production-grade adaptive self-owned transport platform** (Track A success) while hunting theory (Track B).  
**If Track B fails, Track A still ships.** That is success, not failure.

### “Surpass Cloudflare / Tailscale / ngrok”

I disagree with treating this as one scoreboard. Here's what I'd do instead: **multi-axis surpass criteria**. The risk in a single slogan is you “win” marketing and lose every real comparison.

| Axis | CF Tunnel wins today | Tailscale wins today | ngrok wins today | Fabric must win to claim surpass |
|------|----------------------|----------------------|------------------|----------------------------------|
| Global edge + DDoS | Yes | No | Partial | **Do not compete** (accept loss) |
| Zero public origin IP | Yes | Yes (mesh) | Yes | Match |
| Browser ZTNA policy | Yes (Access) | Different model | Paid policy | Optional later |
| Device mesh / any protocol LAN feel | Weak | **Yes** | No | Match or lose deliberately |
| Dev “URL in 5 seconds” | Medium | Medium | **Yes** | Match via single-command Nexus |
| Self-owned (no vendor edge) | No | Partial (Headscale) | No | **Must win** |
| Multipath quota fabric multi-backend | No | No | No | **Must win** |
| Decision-native explainable path control | No | No | No | **Must win if Ω succeeds** |
| Interactive RDP-class private path | Secondary | Strong P2P | Weak | **Must win measured** |
| No Wi‑Fi trust / custom join fabric | N/A | N/A | N/A | **Must win** (Nexus model) |

[Likely] Honest “world novel” claim is possible only on the intersection:

> **Self-owned, decision-native, multipath reverse fabric with a first-class reversible Decision primitive — not a vendor edge, not a WireGuard mesh wrapper, not a demo URL tool.**

If Ω cannot prove the Decision (or better) primitive is irreducible, drop “novel theory” and keep “best self-owned multipath reverse fabric” as product truth.

---

## 1. Final planning decision (this conversation)

### Split into two parallel tracks

```
                    ┌─────────────────────────────┐
                    │   FABRIC NORTH STAR          │
                    │   production adaptive runtime│
                    │   + optional new theory      │
                    └──────────────┬──────────────┘
                                   │
              ┌────────────────────┼────────────────────┐
              ▼                                         ▼
     TRACK A — ENGINEERING                    TRACK B — Ω RESEARCH
     keep shipping                            find primitive/theory
     18.6 → … → 18.12 → RC                    Ω.1 → … → Ω.6
     → debug → optimize → production          may rewrite future majors
              │                                         │
              └──────── feedback only ──────────────────┘
                   (no freeze; no theory cosplay in A)
```

### Non-negotiables from this conversation

1. **Do not freeze implementation** after 18.5.  
2. **RC is not the end** — debug, benchmark, optimize, refactor continue.  
3. **Architecture improves every phase** (maintainability, scalability, performance, observability, reliability).  
4. **No intentional tech debt accumulation.**  
5. **Ω is not feature work.**  
6. **Decision Integrity is a candidate invariant only** — not accepted foundation yet.  
7. **Primitive discovery is highest research priority.**  
8. **Self-critique methodology is mandatory** (K8s/Ray/Temporal/actors/MDPs/planners red-team).  
9. **Hotspot product is built from scratch** under a **new name** (see §4).  
10. **No vendor tunnel cores** (WireGuard product, cloudflared, ngrok agent, Tailscale as dependency).  
11. **ML without training pipelines** = algorithms (bandits, EWMA, PID, Thompson sampling, etc.), not “build an ML model product.”  
12. **Single connection UX**: localhost **or** one domain — one join, many internal paths.

---

## 2. Novelty red-team (survive or die)

Every proposal must answer: *Can X already represent this?*

| Existing paradigm | What it already is | Fabric claim that **dies** | Fabric claim that **might live** |
|-------------------|--------------------|----------------------------|----------------------------------|
| **Kubernetes Pod/Controller** | Desired-state reconcile loop | “We have a control loop” | Decision objects with cryptographic evidence + reversible multipath data plane |
| **Ray** | Distributed tasks/actors for compute | “Distributed adaptive workers” | Network-path Decisions as first-class runtime objects for transport |
| **Temporal** | Durable workflows, replay | “Workflows + history” | Sub-ms path scheduling with Decision integrity under packet loss (workflows too heavy) |
| **Actor model** | Isolated mailbox concurrency | “Message-driven isolation” | Cross-path AEAD session with decision-scoped keys |
| **MDP / RL** | Optimal policy under uncertainty | “We optimize with rewards” | Online algorithms without opaque models + full explainability constraint |
| **Planners** | Goal → action sequences | “Intent → plan” | Binding plans to live multipath transport with fail-closed crypto |
| **MAPE-K autonomic** | Monitor-Analyze-Plan-Execute | “Cognitive loop” | **Only if** loop is grounded in a new primitive, not bus count |
| **Git Commit** | Content-addressed history | — | **Candidate analogy**: Decision as network “commit” |
| **Process (OS)** | Isolation + scheduling unit | — | Decision/Path not equal Process |
| **CF / Tailscale / ngrok** | Edge publish / mesh / named endpoint | “Another tunnel product” | Self-owned decision-native multipath + Nexus join without vendor edge |

### Self-critique checklist (binding for Ω and design reviews)

1. Is this already solved?  
2. Can Kubernetes represent it?  
3. Can Ray represent it?  
4. Can Temporal represent it?  
5. Can planners represent it?  
6. Can actors represent it?  
7. Can MDPs represent it?  
8. Can CF/Tailscale/ngrok represent it as a config mode?  
9. If yes to any: **reject** or state the **irreducible difference** in one sentence.  
10. If difference is only “we wrote it in Go with more packages”: **reject**.

### Multi-expert gate (Track B simulations)

Ideas enter the constitution only after surviving critique from:

- Theoretical CS  
- Distributed systems  
- Runtime engineering  
- Formal methods  
- Performance engineering  
- Security  
- ML / optimization (algorithms, not hype)  
- Research reviewer  
- Red team  

One veto on reducibility or security soundness = back to draft.

---

## 3. Candidate theoretical core (not accepted)

### 3.1 Candidate invariant — Decision Integrity

Every runtime decision should be:

| Property | Meaning |
|----------|---------|
| Explainable | Why this path/action, in human-readable + structured form |
| Evidence-backed | Tied to measurements/observations, not vibes |
| Reproducible | Same evidence + policy → same decision (or explicit randomness seed) |
| Reversible | Rollback / compensate without silent corruption |
| Continuously improvable | Later evidence can supersede without lying about history |

**Status:** CANDIDATE only. May be replaced by a stronger invariant.

### 3.2 Missing primitive (highest Ω priority)

| System | Primitive |
|--------|-----------|
| Git | Commit |
| OS | Process |
| Kubernetes | Pod |
| Actor model | Actor |
| **Fabric** | **???** |

**Working candidates (all unproven):**

| Candidate primitive | One-liner | Red-team threat |
|--------------------|-----------|-----------------|
| **Decision** | Atomic, evidence-linked, reversible choice that mutates runtime disposition | Temporal history + audit log? |
| **Path** | Authenticated multipath leg under a session | QUIC path / MPTCP subflow? |
| **Genome** | Versioned behavioral profile | Config object + semver? |
| **Evidence** | First-class observation with provenance | OpenTelemetry events? |
| **Nexus Membership** | Cryptographic join to a logical access fabric | Tailscale node auth? |
| **Fabric Commitment** | Content-addressed Decision+Evidence bundle (git-like) | Git for ops? |

Ω.1–Ω.3 exist to kill weak candidates and keep one.

### 3.3 Transformation (the “new thing” if theory works)

**Name (product language): Decision-Native Transport (DNT)**  
**Name (research language): Decision-Integral Multipath Runtime**

Transformation thesis:

> Packets still move on sockets. What is new is that **every adaptation of the fabric** (join, path add/drop, class schedule, quota shift, rekey, migrate) is a **Decision** object with integrity properties — and the data plane **cannot** change disposition without one.

That is the attempted jump past:

- CF (edge policy on requests, not local decision calculus)  
- Tailscale (membership/ACL, not multipath decision integrity)  
- ngrok (endpoint publish, not adaptive multipath theory)

[Guessing] whether DNT is irreducible. Track B must prove or abandon.

---

## 4. Rename: Hotspot → **Nexus**

### 4.1 Why rename

“Hotspot” collides with Wi‑Fi AP, phone tethering, and existing AHOE package meaning. It trains the wrong mental model.

### 4.2 Official names

| Old | New | Notes |
|-----|-----|-------|
| Fabric Hotspot (product) | **Fabric Nexus** | Logical secure access fabric |
| Hotspot Anchor | **Nexus Anchor** | Membership authority role |
| Fabric Join Protocol (FJP) | **Nexus Join Protocol (NJP)** | Crypto join, not Wi‑Fi |
| AHOE package `hotspot` | **Overlay Continuity Engine (`overlay`)** | Rename in Track A; not Nexus |
| Marketing “phone hotspot” | **Forbidden phrase** | Use “underlay” + “Nexus” |

### 4.3 Nexus product properties (from conversation + constitution)

| Requirement | Spec |
|-------------|------|
| Built from scratch | No AHOE reuse as Nexus core; AHOE becomes overlay continuity only |
| Enable/disable | Control plane commands (CLI + API). **“NPM” interpreted as Node Package Manager is wrong stack (Go runtime).** Constitution mapping: **Nexus Package Manager / Network Policy Module (NPM)** = control channel name for enable/disable & policy push. If user meant npm.js later, that is a thin client only — core remains Fabric control API. |
| Auto underlay connect | When Nexus enabled, agent auto-binds best underlay and maintains presence; user does not manually re-handshake Wi‑Fi for Fabric identity |
| Single connection UX | One join target: `localhost` **or** one domain — user sees **one** Nexus connection; internally N paths allowed |
| 100% secure (operational definition) | Mutual auth, FS, AEAD, fail-closed, no Wi‑Fi trust, no vendor tunnel, MITM test suite green, compartmentalized backends |
| ML optimization | Algorithms only: EWMA, hysteresis, contextual bandits, PID, percentile estimators — **no training pipeline product** |
| Surpass claim | Only via §0 multi-axis table + measured SLOs |

### 4.4 Security bar (“100%” de-sloganized)

“100% secure” is not a cryptographic term. Fabric uses **Security Completeness Checklist (SCC-1)**:

1. Mutual authentication before app bytes  
2. Forward secrecy  
3. AEAD integrity (inject/modify → detect/drop)  
4. Replay window  
5. No underlay identity trust (Wi‑Fi/WPA irrelevant)  
6. No vendor tunnel in TCB  
7. Compartmentalized path keys  
8. Control-plane auth for NPM commands  
9. Audit of Decisions (when Decision primitive exists)  
10. Independent MITM suite must fail attacker  

SCC-1 = **100% of checklist**, not magical immunity to all future attacks.

---

## 5. Track A — Engineering (continue without freeze)

### 5.1 Philosophy for every phase

Each phase must deliver **feature progress + architecture improvement** in:

- maintainability  
- scalability  
- performance  
- observability  
- reliability  

Debt policy: **no intentional debt**. If forced, file with kill-by phase.

Optimization is **continuous**, not a terminal phase only.

### 5.2 Phase ladder

```
18.6 → 18.7 → 18.8 → 18.9 → 18.10 → 18.11 → 18.12
    → Release Candidate (Hotspot/Nexus-capable RC criteria)
    → Debugging
    → Optimization (continues forever)
    → Production
```

### 5.3 Phase intents (direction, not implementation tickets)

| Phase | Intent | Architecture tax paid in-phase | Nexus relevance |
|-------|--------|--------------------------------|-----------------|
| **18.6** | Truth & seam cleanup: rename AHOE→overlay, README honesty (QUIC stub), go.sum policy, EventType collisions plan, wire Phase 16 or explicitly defer with reason | Remove lying surfaces; debt register hygiene | Pre-Nexus hygiene |
| **18.7** | Runtime Orchestrator hardening (exists 18.7.1): dependency graph truth, health, recovery without fake success | Component model becomes reliable substrate | NPM commands attach here |
| **18.8** | Observability production path: Prometheus-class metrics, decision/event correlation, cardinality limits | Ops truth | Nexus SLOs measurable |
| **18.9** | Transport honesty: either implement Fabric-owned QUIC-like underlay **or** FSC-over-UDP design freeze; kill stub claims | Data plane integrity | Underlay for Nexus |
| **18.10** | **Nexus v0**: NJP join + Nexus Anchor + single FSC path + enable/disable via NPM/control API + single UX endpoint (localhost/domain) | New product surface from scratch | **Core** |
| **18.11** | **Nexus multipath + quota shift**: K paths, path health (real probes), kill-path survival, soft/hard quota shift | Scheduler + reliability | Overlapping tunnels |
| **18.12** | **Application vertical slice**: TCP/RDP-class proxy, SCC-1 MITM suite, soak tests, control UX polish | Security + product proof | Surpass axes measurable |
| **RC** | Nexus-capable RC: SCC-1 + multipath chaos + docs match code | Release discipline | Not “framework RC only” |
| **Debug** | Defect burn-down from real trials | Quality | — |
| **Optimize** | Continuous: latency, CPU, alloc, reorder buffer, bandit weights | Performance | Algorithms, not model zoo |
| **Production** | Ops runbooks validated on real deploy | Reliability | Self-owned edge |

### 5.4 Continuous optimization & ML-without-models

Allowed algorithm classes (examples):

- EWMA / Holt for RTT and loss  
- Hysteresis for path flapping  
- PID or AIMD-like for rate  
- Contextual bandits / UCB / Thompson sampling for path choice **with full logging of arms/rewards**  
- Percentile estimators (p50/p95)  
- Genome-style versioned profiles already in FGTGE — keep auditable  

Forbidden as Track A “novelty”:

- Training large models as a product dependency  
- Unexplainable neural path picker without Decision/evidence trail  

### 5.5 Single-connection UX (engineering requirement)

```
User / app
   │
   │  one target:  nexus://localhost  OR  nexus://nexus.example.com
   ▼
Fabric Edge (Nexus enabled via NPM command)
   │
   │  internally: N FSC paths to backend pool (invisible to user)
   ▼
Backend pool / services
```

Enable/disable:

```
fabric npm nexus enable
fabric npm nexus disable
# or HTTP control API equivalent
```

When enabled: auto underlay select + maintain presence.  
When disabled: fail closed, no silent plaintext.

### 5.6 Track A exit criteria to Production

1. SCC-1 green  
2. Single-connection UX works  
3. K≥3 paths; kill one; session lives  
4. Quota shift demonstrated  
5. Metrics + runbooks used in a real incident drill  
6. No known intentional debt without kill date  
7. Benchmarks vs self-baseline and vs self-hosted reverse tunnel (not fake CF global win)

---

## 6. Track B — Ω Research (parallel, independent)

### 6.1 Purpose

Discover whether Fabric can rest on a **genuinely new computational foundation**.  
Not: more features.  
Not: more buses.

### 6.2 Stages

| Stage | Goal | Output | Kill criteria |
|-------|------|--------|---------------|
| **Ω.1** Find invariant | Decide if Decision Integrity (or better) holds as *the* invariant | Written invariant + counterexamples | If every property is already standard audit logging → kill |
| **Ω.2** Discover primitive | One primitive like Commit/Process/Pod/Actor | Primitive definition + algebra sketch | If reducible to Pod/Actor/Workflow/Path in one paragraph → kill |
| **Ω.3** Fabric mathematics | Types, composition, refinement, metrics of Decisions/Paths | Math note (even informal set/category form) | If math only renames existing CSP/π-calculus without new theorems of interest → revise hard |
| **Ω.4** Execution semantics | Small-step / big-step semantics for runtime | Semantics doc + examples | If equivalent to existing actor semantics → distinguish or die |
| **Ω.5** Runtime calculus | Operational laws: composition, isolation, rekey, migrate | Calculus + laws (congruence, safety) | No laws → not calculus |
| **Ω.6** Formal comparison | Proof or rigorous argument vs K8s/Ray/Temporal/actors/MDP/CF-TS-ngrok models | Comparison paper-grade note | If “we’re different because Go monorepo” → fail Ω |

### 6.3 Ω process rules

1. Simulate multi-expert criticism before promotion.  
2. Prefer rejection.  
3. Implementation may ignore incomplete Ω.  
4. Only **surviving** Ω results may mandate Track A redesign (versioned: Fabric 1.x theory-informed).  
5. Estimated remaining conceptual work: **~50%** (conversation conclusion) — treat as [Guessing] magnitude, not schedule.

### 6.4 Decision Integrity research protocol (Ω.1 starter)

For a candidate decision D:

```
D = {
  id,
  subject,          # path | join | shift | rekey | migrate
  inputs_evidence[],
  policy_version,
  algorithm_id,
  randomness_seed?,
  outputs_actions[],
  inverse_actions[],  # reversibility
  confidence,
  timestamp
}
```

Prove or disprove:

- Explainability completeness  
- Evidence sufficiency  
- Reproducibility under concurrency  
- Reversibility under partial failure  
- Improvement without history rewrite  

If any property is impossible at line rate, refine invariant (e.g. “eventual integrity” vs “strict”).

---

## 7. How Track A and Track B interact

| Event | Rule |
|-------|------|
| Ω finds reducibility | Document; keep shipping A; drop novelty marketing |
| Ω finds strong primitive | Freeze marketing claims until A can express primitive without theater |
| A needs a design choice | Prefer reversible, evidence-logged options (cheap alignment with candidate invariant) |
| Conflict | **Safety and shipping truth beat theory elegance** until Ω.6 passes |
| RC | Can ship **without** Ω complete |
| Major version after Ω success | May re-core around primitive |

---

## 8. Long-term “final version” roadmap (direction)

Not a date commitment. A **maturity arc**.

```
M0  Framework RC (today-ish) — engines exist, Nexus absent
M1  Nexus v0 single path + SCC-1 + single UX connection
M2  Nexus multipath + quota pool (10–12 backends class)
M3  Production self-owned fabric (ops proven)
M4  Decision-native runtime (only if Ω.2–Ω.5 survive)
M5  Theory-informed Fabric 1.x (calculus guides APIs)
M6  Optional: formal verification of critical semantics
```

**Final version definition (engineering):**  
Self-owned Nexus fabric that wins the §0 axes marked “must win,” with continuous optimization and no intentional debt.

**Final version definition (theory, optional):**  
Irreducible primitive + invariant + semantics + comparison that expert red-team cannot collapse into K8s/Ray/Temporal/actors/MDP/vendor tunnels.

If M4–M6 never unlock: **M3 is still a complete success.**

---

## 9. Work estimate (honest)

| Area | Remaining | Tag |
|------|-----------|-----|
| Conceptual / Ω | ~half the theory work | [Guessing] |
| Nexus product engineering | Most of product not started | [Certain] |
| Framework polish 18.6–18.9 | Substantial but known | [Likely] |
| “Surpass all vendors globally” | Not a finite engineering task | [Certain] — wrong goal |
| “Surpass on self-owned multipath + decision integrity axes” | Finite if scoped | [Likely] |

---

## 10. Immediate direction decisions (this conversation locks)

1. **Dual track is official.**  
2. **Hotspot product name → Fabric Nexus** (AHOE → overlay continuity).  
3. **Do not freeze A.**  
4. **Ω.2 primitive is research #1.**  
5. **Decision Integrity is candidate only.**  
6. **Surpass = multi-axis table, not slogan.**  
7. **NPM = Nexus control channel for enable/disable/policy** (not Node.js core).  
8. **Single connection UX** with internal multipath.  
9. **ML = algorithms, not model product.**  
10. **Implementation not in this conversation’s deliverable** — direction artifacts only.

---

## 11. Confidence summary

| Statement | Tag |
|-----------|-----|
| Fabric is not yet novel theory | [Certain] |
| Composition of known systems | [Certain] |
| Dual track is correct organizational move | [Likely] |
| Decision Integrity will be the final invariant | [Guessing] |
| A primitive exists that is irreducible | [Guessing] |
| Self-owned multipath Nexus can beat vendors on selected axes | [Likely] |
| Can beat CF global edge | [Certain] no (don’t try) |

---

## Sources (external, for red-team context)

- [Cloudflare Tunnel vs Tailscale Funnel vs Ngrok](https://behind.cloud/cloudflare-tunnels-vs-tailscale-funnel-vs-ngrok-secure-exposure-tools-compared)  
- [Reverse tunnel model (ngrok / CF / Tailscale / frp)](https://portfolio.hagzag.com/blog/reading-lists/path2zerotrust/the-reverse-tunnel/)  
- [ngrok vs Tailscale primitives](https://ngrok.com/compare/tailscale)  
- [Cloudflare Tunnel vs Tailscale](https://intellizu.com/articles/cloudflare-tunnel-vs-tailscale/)  
- Internal: Phase 18.5 research, constitution `mockup.md`, deep research 2026-07-26  

---

**End of dual-track roadmap (direction).**
