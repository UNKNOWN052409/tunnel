# Phase 18.4 — ICEE State of the Art Research

> **Web access: NOT AVAILABLE.** This research is based on prior knowledge of the
> referenced systems and academic literature. All claims should be independently
> verified before publication.

## 1. Context-Aware Computing

### Schilit's Taxonomy (1994)
- **Three categories:** computing context, user context, physical context
- **Active vs passive:** systems that adapt automatically vs. systems that present context for user decisions
- **Fabric ICEE position:** ICEE is active (makes recommendations) with passive explainability output for user visibility

### Dey's Definition (2001)
- "Any information that can be used to characterize the situation of an entity"
- **Key insight:** context is not static — it's continuously acquired and evolves
- **Fabric:** ContextSnapshot is a point-in-time capture with timestamp and per-field confidence, designed for continuous refresh

### Android Context System
- **Hardware sensors + OS signals → activity recognition**
- **Limitation:** Google Play Services dependency, cloud processing
- **Fabric ICEE advantage:** 100% local, no external service calls, no hidden surveillance

## 2. Intent-Based Networking (IBN)

### Cisco IBN (2017+)
- **Architecture:** Translation → Validation → Assurance → Remediation
- **Intent Northbound API** accepts business policies, translates to network config
- **Fabric comparison:** ICEE's IntentEngine does NOT accept natural-language business policies — it classifies runtime intent from observable signals, which is a fundamentally different (runtime-level vs business-level) approach

### IETF NMRG's Intent-Based Networking
- **Intent = "what should happen" without specifying "how"**
- **Key tension:** IBN assumes a human operator expresses intent; ICEE infers intent from behavior
- **Fabric position:** ICEE supports both — explicit user-defined policies (CustomUserPolicy) AND inferred intent (12 predefined classes)

### Huawei's Intent-Driven Network (IDN)
- CloudEngine platform: intent decomposition → policy generation → closed-loop verification
- **Fabric comparison:** Huawei IDN is full-stack (switches, controllers, orchestrators). Fabric ICEE is a runtime-level engine inside a single node, operating at microsecond timescales.

## 3. Autonomic Computing & MAPE-K

### IBM Autonomic Computing (2001)
- **MAPE-K loop:** Monitor → Analyze → Plan → Execute over a Knowledge base
- **Fabric architecture:** The entire CCF (Cognitive Connectivity Fabric) is MAPE-K. ICEE is the "Analyze" and "Plan" stages focused on context fusion and recommendation.

### MAPE-K Variants
| Variant | Extension | Fabric Equivalence |
|---------|-----------|-------------------|
| MAPE-K + Simulation | M+A+P+Simulate+E+K | CCF pipeline with optional simulation stage |
| MAPE-K + S (Security) | Adds security monitoring | Fabric has separate SecurityEngine |
| RPM (Run-Pause-Monitor) | For real-time adaptation | Not applicable — Fabric is always-running |

### Feedback Loops
- **First-order (reactive):** direct sense-respond (e.g., circuit breaker)
- **Second-order (adaptive):** adjusts parameters based on trends (Fabric's optimizer)
- **Third-order (reflective):** meta-learning what works (ICEE's ExperienceEngine)
- **Fabric ICEE is third-order:** it tracks confidence trends and adjusts future recommendations based on past outcomes

## 4. Explainable AI (XAI)

### LIME (Local Interpretable Model-agnostic Explanations)
- Perturbs inputs → measures output changes → learns local surrogate model
- **Fabric ICEE doesn't use LIME** (too heavy, requires ML runtime). Instead uses structured explainability: every recommendation carries `Why`, `Observations`, `Policies`, `Evidence`, `Assumptions`.

### SHAP (SHapley Additive exPlanations)
- Game-theoretic feature attribution
- **Not feasible in stdlib Go:** requires linear algebra library

### DARPA XAI (2017-2021)
- **Three tiers:** (1) interpretable models, (2) explanation generation, (3) human-compatible explanations
- **Fabric ICEE tier:** Tier 1 (interpretable heuristic classifiers) + Tier 2 (template-based explanation generation)

### Comparison with other runtime XAI

| System | Explainability approach | Coverage |
|--------|------------------------|----------|
| Fabric ICEE | Structured meta (why, observations, policies, evidence, assumptions) | Every recommendation |
| Kubernetes Recommender | Resource usage percentile charts | Only resource recommendations |
| AWS Compute Optimizer | ML-based with utilization graphs | Only compute recommendations |
| OpenAI o1 (chain-of-thought) | Natural language reasoning trace | Opaque — no structured fields |

## 5. Policy-Based Systems

### XACML (eXtensible Access Control Markup Language)
- **Components:** PEP (Policy Enforcement Point) → PDP (Policy Decision Point) → PIP (Policy Information Point)
- **Fabric equivalence:** ICEE = PDP (recommends), runtime subsystems = PEP (executes, when control plane chooses to)

### OPA/Rego
- Sidecar process, Rego policy language, partial evaluation
- **Fabric comparison:** ICEE does not embed Rego — uses in-process Go heuristic evaluation. Trade-off: less expressive policy language, zero IPC overhead.

## 6. Runtime Adaptation Systems

### OpenAdapt (MIT)
- Adaptive middleware for ubiquitous computing
- Context widgets, interpreters, and aggregators
- **Fabric similarity:** ContextEngine is similar to an aggregator — fuses multiple signal sources into a unified context snapshot

### Odyssey (CMU)
- Application-aware adaptation for mobile environments
- **Key insight:** applications know best what they need — expose API for applications to declare intent
- **Fabric ICEE:** supports both inferred intent AND explicit application-declared intent via CustomUserPolicy

### Chromium Adaptive Scheduling
- CPU burst detection for power/performance tuning
- **Fabric equivalence:** IntentEngine's "SoftwareDev" and "AIWorkloads" classification triggers different scheduling recommendations

## 7. Honest Comparison

### Where Fabric ICEE excels
1. **Zero dependencies** — works on any Go platform, no JVM, no sidecar, no SQL
2. **Structured explainability** — every recommendation has machine-parseable fields, not just natural language
3. **Local-first privacy** — no data leaves the process, no cloud dependency
4. **Intent + Context + Experience fusion** — combining all three is rare in a single runtime engine

### Where Fabric ICEE is weaker
1. **No ML** — heuristic classifiers are less accurate than neural or gradient-boosted alternatives. Intent classification may miss subtle patterns.
2. **No feedback verification loop** — recommendations are emitted but not tracked for outcomes (noted as D-050 in Architecture_Debt.md)
3. **No natural language interface** — unlike IBN systems, ICEE doesn't accept "I need low latency" as input. Users must configure policies through the config system.
4. **Context snapshot is synchronous** — may miss rapidly changing conditions between snapshots
5. **No distributed context** — ICEE operates on single-node context, not federated across DCFE peers

### Verdict
ICEE is a "good enough" runtime-level context-aware recommendation engine designed for the Fabric runtime's zero-dependency constraint. For the target use case (single-node runtime optimization), the heuristic approach with structured explainability is appropriate. For federated or ML-accelerated scenarios, explicit architecture debt is recorded.

---

*Research compiled for Phase 18.4 — Intent, Context & Experience Engine (ICEE).*
*NOT VERIFIED for web sources — no network access available.*
