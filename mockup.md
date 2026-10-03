# FABRIC CONSTITUTION + MASTER MOCKUP STORE

**File:** `mockup.md`  
**Role:** Single source of truth for vision, philosophy, architecture mockups, history, current state, and future layers.  
**Version under mockup:** `0.1.0-rc.1`  
**Last updated:** 2026-07-26  
**Status:** Living constitution — not marketing. Claims tagged with confidence.  
**Direction authority:** `docs/ROADMAP_DUAL_TRACK.md` (post-18.5 dual track; this file stores constitution + mockups).

> **Hard rule for this file:**  
> - Do **not** depend on WireGuard, Cloudflare Tunnel, OpenMPTCProuter, Speedify, frp, rathole, or any third-party tunnel product as an implementation dependency.  
> - Product access fabric is **Fabric Nexus** (renamed from Hotspot) — logical secure join fabric — **not** IEEE 802.11 AP mode, **not** Wi‑Fi handshake, **not** carrier tethering APIs. Phrase “phone hotspot” is **forbidden** in product language.  
> - Existing package `hotspot` (AHOE) is **Overlay Continuity**, not Nexus. Track A renames conceptually.  
> - “Unified API like multi-model LLM gateway” is an **analogy only** for multi-backend path selection. It is not an LLM product.  
> - Crypto uses **Go standard library primitives only** (or Fabric-owned pure-Go code). No external tunnel stacks.  
> - Mockups that are not implemented are marked `MOCK`. Code that exists is marked `LIVE`.  
> - **Dual track is official:** Track A engineering continues 18.6→18.12→RC→debug→optimize→production; Track B Ω research hunts primitive/theory in parallel. Implementation is not frozen.  
> - **Novelty is unproven** until Ω.2–Ω.6 survive red-team. Do not market “novel theory” as shipped fact.

---

# Chapter 1 — Vision

## 1.1 One-sentence vision

Fabric is a **self-owned secure multipath transport fabric** that creates a **Fabric Nexus** — a software-defined access layer — so that high-value sessions (first target: RDP-class interactive + bulk) ride **many overlapping Fabric tunnels** to **many backend nodes (VPS pool)** under **one session identity**, with security properties that do not require trusting Wi‑Fi handshakes or third-party tunnel vendors. Long-term, if Ω research succeeds, the runtime becomes **Decision-Native Transport (DNT)**; until then, vision is a production-grade self-owned fabric, not a claimed new theory.

## 1.2 What “Fabric Nexus” is (and is not)

| Term | Meaning in Fabric | NOT meaning |
|------|-------------------|-------------|
| **Fabric Nexus** | A logical zone: peers join via **Nexus Join Protocol (NJP)** over any underlay IP path. Membership is cryptographic. | Not Android/iOS “Personal Hotspot”, not Wi‑Fi SSID, not WPA2/3 handshake, not old AHOE package |
| **Nexus Anchor** | Membership authority role (issues tickets, pool digest) | Not a Wi‑Fi AP |
| **Underlay** | Whatever IP connectivity already exists (Ethernet, cellular data, existing Wi‑Fi as dumb pipe); auto-bound when Nexus enabled | Fabric does not replace radio firmware |
| **Overlapping tunnels** | N concurrent Fabric Secure Channels (FSC) under one Fabric Session ID; **user sees one connection** (localhost or one domain) | Not N user-visible VPNs |
| **Backend pool** | 10–12 (or N) Fabric Nodes on VPS/metal | Not Cloudflare edge |
| **NPM** | **Nexus Policy/Package Module** — control channel commands to enable/disable Nexus and push policy (CLI/API). Not Node.js as core runtime. | Not “install with npm install” as architecture |
| **Speedrun** | Use full available underlay capacity for classified flows without artificial per-tunnel caps; shift backends on quota | Not “infinite bandwidth” |
| **SCC-1** | Security Completeness Checklist (operational “100% secure”) | Not magical immunity to all attacks |

## 1.3 Security vision (non-negotiable)

1. **No Wi‑Fi trust:** Fabric authentication never relies on 802.11 association, WPA, or captive portal.  
2. **No MITM by underlay:** All Fabric payloads are end-to-end authenticated and encrypted between Fabric peers. A compromised Wi‑Fi AP or carrier middlebox sees only opaque datagrams/streams.  
3. **No third-party tunnel trust:** No WireGuard daemon, no cloudflared, no external VPN brand in the trust chain.  
4. **Mutual authentication:** Both ends prove identity before any application byte flows.  
5. **Forward secrecy:** Session keys ephemeral; compromise of long-term key does not decrypt past sessions.  
6. **Compartmentalization:** Compromise of one backend node does not yield keys for all paths.  
7. **Outbound-first:** Nodes behind NAT open **Fabric Reverse Presence** outward; no requirement to open inbound firewall for RDP.

[Certain] These are **requirements**. Implementation status today: **not met** for a full Fabric Hotspot product (see Chapter 5–10).

## 1.4 Product north star (measurable)

When vision is real, this demo works on real hardware:

1. Fabric Edge on host A joins Fabric Hotspot H.  
2. Fabric opens **K≥3** overlapping tunnels to **K backends**.  
3. RDP (or any TCP) enters local Fabric proxy.  
4. Kill backend 1 mid-session → interactive session survives.  
5. Soft quota on backend 2 → bulk shifts to backend 3.  
6. Attacker on underlay path cannot read or inject application bytes (MITM fail).  
7. No Wi‑Fi handshake involved in Fabric identity.

Until that demo exists, vision is **MOCK**, not shipped product.

---

# Chapter 2 — Engineering Philosophy

## 2.1 Ordered principles (from `docs/rule.md`, binding)

```
Correctness
  → Maintainability
    → Performance
      → Reliability
        → Scalability
          → Security
            → Simplicity
              → Extensibility
```

Never sacrifice correctness only for performance.  
Never sacrifice security for “demo speed” on the Fabric Hotspot path.

## 2.2 Fabric-specific philosophy addenda

| Rule | Why |
|------|-----|
| **Build protocol, not glue** | If the answer is “wrap WireGuard,” the constitution is violated. |
| **Stdlib crypto primitives, custom protocol** | X25519, HKDF, ChaCha20-Poly1305, Ed25519 are tools; WireGuard is a product/protocol we do not import. |
| **No mock success on data plane** | Simulated migration / fake probes are **constitution violations** once Hotspot Phase starts. |
| **Trial-and-error on real underlay** | Unit tests ≠ done. Real sockets, real NAT, real RDP. |
| **Cognitive layers serve data plane** | Genome/Twin/ICEE may advise; they must not block bytes. |
| **One vertical slice before twenty packages** | Prefer one working FSC path over ten unwired engines. |
| **Honesty in docs** | README must not claim QUIC complete when stubs exist. |

## 2.3 What we refuse

- Vendor tunnel dependencies as core path.  
- Wi‑Fi security as Fabric security.  
- “Unlimited bandwidth” marketing.  
- Phase completion defined only by documentation volume.  
- XOR / homebrew “encryption” as production sealing.

---

# Chapter 3 — Architecture Principles

## 3.1 Layer cake (target)

```
┌──────────────────────────────────────────────────────────┐
│ L7  Application adapters (RDP/TCP/UDP proxy, SOCKS)      │  MOCK→LIVE partial (SOCKS)
├──────────────────────────────────────────────────────────┤
│ L6  Fabric Session (one ID, many paths, QoS classes)     │  MOCK (tunnel.Session partial)
├──────────────────────────────────────────────────────────┤
│ L5  Path Scheduler + Quota Controller + Reorder          │  MOCK
├──────────────────────────────────────────────────────────┤
│ L4  Fabric Secure Channel (FSC) — custom crypto channel  │  MOCK
├──────────────────────────────────────────────────────────┤
│ L3  Fabric Hotspot Control (join, presence, membership)  │  MOCK (AHOE ≠ this)
├──────────────────────────────────────────────────────────┤
│ L2  Fabric Transport (TCP/UDP/TLS raw underlay sockets)  │  LIVE partial
├──────────────────────────────────────────────────────────┤
│ L1  Underlay IP (cellular/ethernet/wifi-as-pipe)         │  OS-owned
└──────────────────────────────────────────────────────────┘
```

## 3.2 Core principles

1. **Identity above address:** Session and node IDs outlive IP changes.  
2. **Hotspot is logical:** Membership is cryptographic, not radio.  
3. **Paths are disposable:** Backends and underlay routes fail; sessions should not.  
4. **Classify then schedule:** Interactive vs bulk never share the same loss tolerance.  
5. **Quota is first-class:** Backend limits drive shift; not an afterthought.  
6. **Outbound presence:** Reverse dial from edge/backend as needed for NAT.  
7. **Zero third-party tunnel core:** Only Fabric FSC on the trusted path.  
8. **Observability is mandatory:** Every path shift emits events.  
9. **Fail closed on auth:** No plaintext application fallback.  
10. **Stdlib-first runtime:** External deps only if constitution amendment passes (today: none in go.mod).

## 3.3 Trust boundaries

```
[App] --local--> [Fabric Proxy] ==FSC== [Fabric Node Pool] --local--> [Service]
                      ^                         ^
                      |                         |
                 Edge identity            Node identity
                 (Hotspot member)         (Backend member)
```

Underlay operators (ISP, Wi‑Fi AP, VPS host network) are **untrusted**.  
Local host OS is **semi-trusted** (same as any VPN).  
Fabric peers are trusted only after mutual auth.

## 3.4 Custom Hotspot model (MOCK blueprint)

### Fabric Hotspot Anchor (FHA)

A process role that:

- Holds Hotspot long-term keypair (Ed25519).  
- Issues **membership tickets** (short-lived) to joining edges.  
- Publishes **backend pool directory** (node IDs + endpoints + quotas).  
- Does **not** run 802.11.  
- May run on the same machine as Edge or on a dedicated small node.

### Fabric Join Protocol (FJP) — MOCK steps

1. Edge → Anchor: `JoinHello` (edge ephemeral X25519, edge identity proof).  
2. Anchor → Edge: `JoinChallenge` (nonce, hotspot cert, pool digest).  
3. Edge → Anchor: `JoinAuth` (signed response, capabilities).  
4. Anchor → Edge: `JoinGrant` (membership ticket, path seeds, policy).  
5. Edge opens FSC to backends listed in grant (overlapping tunnels).  

No SSID. No WPA. No captive portal. If underlay is Wi‑Fi, Wi‑Fi is only L1 plumbing.

### Fabric Secure Channel (FSC) — MOCK crypto profile

**Primitives (stdlib / pure-Go Fabric code only):**

| Role | Primitive |
|------|-----------|
| Identity | Ed25519 long-term keys |
| ECDH | X25519 ephemeral |
| KDF | HKDF-SHA256 |
| AEAD | ChaCha20-Poly1305 |
| Transcript hash | SHA-256 |
| Optional PQ later | deferred (not in v1 mockup) |

**Properties:** mutual auth, forward secrecy, replay protection (nonce/window), rekey, no reliance on TLS PKI of the public web (Fabric trust store).

This is **not WireGuard**. Same *class* of primitives as modern secure tunnels is unavoidable if we want real security; the **protocol framing, handshake messages, multipath binding, and hotspot membership** are Fabric-owned.

### Overlapping tunnels under one session

```
FabricSession S
  ├── Path P1  FSC → Node N1 (VPS)
  ├── Path P2  FSC → Node N2
  ├── ...
  └── Path P12 FSC → Node N12
Scheduler binds flows → paths
QuotaController shifts on soft/hard limits
ReorderBuffer for multipath spray (bulk only by default)
```

### Anti-MITM guarantees (target)

| Attack | Defense |
|--------|---------|
| Underlay passive sniff | AEAD ciphertext only |
| Underlay active inject | Auth tags fail → drop |
| Rogue “hotspot” Wi‑Fi AP | Irrelevant — Fabric does not auth via Wi‑Fi |
| Rogue Fabric Anchor | Edge pins Anchor identity / TOFU with out-of-band fingerprint |
| Compromised single VPS | Path keys compartmentalized; session rekeys remaining paths |
| Replay | Nonce window + epoch |

---

# Chapter 4 — Complete History (Phase 1 → 18.5)

[Certain] Derived from `docs/CHANGELOG.md`, `docs/report.md`, package tree, git log.

| Phase | Name | Outcome | Product relevance to Fabric Hotspot |
|-------|------|---------|-------------------------------------|
| 1 | Runtime Kernel | Scheduler, memory, config, eventloop | Foundation LIVE |
| 2 | Universal Transport | TCP/UDP/TLS/UDS/SOCKS5/HTTP11 | LIVE partial; QUIC **stub** |
| 3 | Tunnel & Session | Client tunnel, sessions, channels | Scaffolding LIVE; reverse/FSC **MOCK** |
| 4 | Routing intelligence | Route selection, fallback | LIVE partial |
| 5 | Performance optimize | Adaptive optimize packages | LIVE framework |
| 6 | Knowledge engine | KPDE + subpackages | LIVE framework |
| 7 | Resilience | Circuit, health, recover | LIVE partial (some fake success) |
| 8 | Orchestration workflows | Workflow engine | LIVE framework |
| 9 | Distributed / federation | SWIM, DCFE | LIVE membership-ish |
| 10 | Adaptive intelligence | Optimize extensions | LIVE framework |
| 11 | Zero Trust security | RBAC/ABAC scaffolding | LIVE partial; crypto weak spots |
| 12 | Plugin + SDK | Hot-reload, sandbox | LIVE framework |
| 13 | Control plane + CLI | REST API surface | LIVE partial; many not-implemented |
| 14 | Observability | Events, metrics, alerts, diagnostics | LIVE partial |
| 15 | Deploy lifecycle | Backup/upgrade/migrate | LIVE framework |
| 16 | Platform / hardware / accel | Detection + acceleration | LIVE code **unwired** |
| 17 | Global architecture audit | Findings + debt | Process |
| 18 | RC + governance docs | Docs, gates, VERSION 0.1.0-rc.1 | Process |
| 18.1 | CCF cognitive buses | Coordination layer design | Framework; package wiring uneven |
| 18.2 | AHOE “hotspot” | Interface overlay continuity | **Misnamed vs Constitution Hotspot** |
| 18.3 | Digital Twin (NDT) | twin package | LIVE models |
| 18.4 | ICEE | Intent/context/experience | LIVE framework |
| 18.5 | FGTGE genome | Flow/transport genomes | LIVE framework |
| 18.6–18.12 | See Chapter 16 | Mixed | — |

**Historical flaw:** Phase 18.2 named “Hotspot” for interface mobility, not for Constitution Fabric Hotspot. That naming debt must be resolved (rename AHOE → Overlay Continuity; reserve `hotspot` for FHA/FJP).

---

# Chapter 5 — Current Runtime

## 5.1 Identity

| Field | Value |
|-------|-------|
| Module | `github.com/fabric/fabric-runtime` |
| Version | `0.1.0-rc.1` |
| Language | Go 1.26.3+ |
| Dependencies | **None** in go.mod; **go.sum missing** |
| Daemon | `cmd/fabricd` |
| Public construct | `api.RuntimeBuilder` → `api.FabricRuntime` |

## 5.2 Lifecycle (LIVE)

```
Build → Init → Start subsystems → Run → Drain/Shutdown
```

Builder flags enable: router, optimize, knowledge, resilience, orchestration, federation, hotspot (AHOE), digital twin, ICEE, FGTGE, platform, hardware accel, transport, tunnel, runtime orchestrator.

## 5.3 Honest runtime grade

| Dimension | Grade | Note |
|-----------|-------|------|
| Compiles / unit tests | Pass (as of last audit) | [Certain] per AUDIT_RESULTS_DEEP |
| Production ops | Not ready | Prometheus gap, stubs |
| Fabric Hotspot product | **Not started as defined in Ch.1** | AHOE ≠ FHA |
| Security bar Ch.1.3 | **Fail** | No FSC, XOR notes, simulated paths |

---

# Chapter 6 — Current Components

## 6.1 Package map (LIVE inventory)

| Package | Role | Hotspot relevance |
|---------|------|-------------------|
| `core` | Types, phases | Base |
| `scheduler` | Work-stealing / sharded queues | Will schedule FSC jobs |
| `memory` | Slab/arena/buffer pools | Hot path buffers |
| `config` | Config manager + history | Policy |
| `transport/*` | TCP UDP TLS UDS SOCKS HTTP11 | Underlay sockets LIVE |
| `transport/future` | QUIC/HTTP3 interfaces | **STUB ONLY** |
| `tunnel` | Tunnel/session/channel | Session scaffolding |
| `router` | Routes + fallback | Path selection partial |
| `hotspot` | AHOE overlay continuity | **Wrong product meaning** |
| `resilience` | Heal/circuit | Path health later |
| `distributed` | Membership/federation | Backend pool later |
| `security` | ZT, tokens, audit, plugin verify, protector | Must harden for FSC; plugin verify LIVE (HMAC compare); ConfigProtector LIVE (AES-256-GCM) |
| `knowledge/*` | Rules/policies/decisions | Policy for shift |
| `optimize/*` | Resource/IO/CPU adapt | Secondary |
| `orchestration` | Workflows | Secondary |
| `orchestrator` | Component registry (18.7.1) | Runtime wiring |
| `observability` | Events/metrics/alerts | Required |
| `control` | REST management | Unified control surface |
| `plugin` + `sdk` | Extensions | Optional adapters |
| `deploy` | Lifecycle packaging | Ops |
| `platform` / `hardware` / `acceleration` | Detection | Unwired |
| `twin` | Digital twin models | Planning/sim |
| `icee` | Intent recommendations | Advisory |
| `genome` | Flow/transport genomes | Advisory ML-ish |
| `automation` | Triggers | Ops |

## 6.2 Component status tags

```
LIVE     = code exists and is meaningful
PARTIAL  = exists but incomplete or unwired
STUB     = interfaces / simulated success
MOCK     = constitution only (this file)
ABSENT   = not in tree
```

| Constitution component | Status |
|------------------------|--------|
| Fabric Hotspot Anchor | ABSENT (AHOE is not it) |
| Fabric Join Protocol | ABSENT |
| Fabric Secure Channel | ABSENT |
| Multipath scheduler | ABSENT |
| Reorder buffer | ABSENT |
| Quota controller / instance shift | ABSENT (field only) |
| RDP/TCP local proxy product path | PARTIAL (SOCKS5 exists) |
| Backend pool directory | ABSENT |
| Mutual auth identity store | PARTIAL |
| **Control plane handlers** | LIVE (config.diff/preview/export, transport.list, tunnel.list, router.routes/policies all real; plugin.start/stop/reload, lifecycle.restart honest error — no fake-"ok") |
| **Plugin signature verification** | LIVE (HMAC compare, not discard) |
| **Config encryption** | LIVE (AES-256-GCM, no longer XOR) |
| **Resilience recovery actions** | LIVE (no simulated success) |
| **Federation connections** | LIVE (no simulate fallback; fails honestly when no transport) |
| **Leader election** | PARTIAL (campaign real via transport; local-priority fallback when transport nil) |
| **Node lifecycle join** | LIVE (no simulate fallback; fails honestly when no transport/no peers) |
| **Hotspot migration** | HONEST ERROR (no longer simulated success) |
| **Auth transport wiring** | LIVE (AuthenticatedTransport wired into subsystems, no longer discarded) |

---

# Chapter 7 — Current APIs

## 7.1 Go public API (LIVE)

`pkg/runtime/api`:

- `NewRuntimeBuilder(name) *RuntimeBuilder`
- Builder: `WithConfig`, `WithDebug`, `WithLogLevel`, `WithRouter`, `WithOptimizer`, `WithKnowledge`, `WithResilience`, `WithOrchestration`, `WithFederation`, `WithHotspot`, `WithDigitalTwin`, `WithICEE`, `WithFGTGE`, `WithPlatform`, `WithHardwareAcceleration`, `WithTransport`, `WithTunnel`, `WithRuntimeOrchestrator`, `Build`
- `FabricRuntime`: `Init`, `Shutdown`, accessors for Scheduler, Config, Logger, Metrics, Health, TransportManager, TunnelManager, Router, Optimizer, Knowledge, Resilience, Orchestration, Federation, EventBus, …

## 7.2 HTTP control API (LIVE surface / PARTIAL handlers)

Base: `/api/v1/` (versioned), plus `/healthz`.

| Route | Intent | Implementation honesty |
|-------|--------|------------------------|
| `system/status`, `system/info` | Runtime status | Partial |
| `config`, `config/validate` | Config | Partial |
| `config/diff|preview` | Config ops | LIVE (real diff/preview using config.History) |
| `config/rollback|import` | Config ops | HONEST ERROR (rollback stub in ConfigManager; no Merge API) |
| `config/export` | Config ops | LIVE (real snapshot keys + version) |
| `health`, `health/details` | Health | Partial |
| `metrics` | Metrics | Partial (not Prometheus) |
| `scheduler/status|stats` | Scheduler | Partial |
| `router/status` | Router | LIVE (enabled/disabled check) |
| `router/routes|policies` | Router | LIVE (real Routes() + Policies() via RoutingEngine) |
| `plugins/list|status` | Plugins | LIVE (directory scan with status "unknown") |
| `plugins/start|stop|reload` | Plugins | HONEST ERROR (no plugin subsystem integrated) |
| `transports` | Lists | LIVE (real transport.Registry.List) |
| `tunnels` | Lists | LIVE (real tunnel.Registry.List) |
| `knowledge/policies` | KPDE | Partial |
| `resilience/status` | Resilience | Partial |
| `orchestration/status` | Workflows | Partial |
| `federation/status|nodes` | Federation | Partial |
| `security/identities|roles` | Security | Partial |
| `lifecycle/shutdown|restart` | Lifecycle | shutdown error-propagated; restart HONEST ERROR (no Restart API) |
| `observability/*` | Traces, profiles, alerts, events, logs | Partial |

## 7.3 Future Fabric Hotspot API (MOCK)

Analogy only (LLM gateway style routing):

```
POST   /api/v1/hotspot/join          # FJP join
GET    /api/v1/hotspot/status
GET    /api/v1/session               # list fabric sessions
POST   /api/v1/session               # open session (app bind)
POST   /api/v1/session/{id}/paths    # add overlapping path
DELETE /api/v1/session/{id}/paths/{p}
GET    /api/v1/pool                  # backend nodes + quotas
POST   /api/v1/pool/{node}/shift     # force quota shift
GET    /api/v1/pool/{node}/health
POST   /api/v1/proxy/tcp             # local app ingress
```

Not implemented. Do not document as shipped.

## 7.4 Tunnel interfaces (LIVE scaffolding)

`tunnel.Tunnel`, `tunnel.Session`, `tunnel.Channel` with states including `Migrating`.  
Client tunnel `Dial` exists. Full reverse presence + FSC binding = MOCK.

---

# Chapter 8 — Current Event Model

## 8.1 LIVE

`observability` provides:

- `EventRegistry` with typed registration  
- `ExtendedEvent`, filters, retention, replay  
- Correlator  
- Ranges for spans, profiles, snapshots, alerts, performance, security traces  
- EventBus used across runtime  

## 8.2 MOCK events for Fabric Hotspot

| Event | When |
|-------|------|
| `hotspot.join.granted` | Membership ticket issued |
| `hotspot.join.denied` | Auth fail |
| `fsc.handshake.ok` | Path crypto up |
| `fsc.rekey` | Keys rotated |
| `path.up` / `path.down` | Path health |
| `path.shift` | Quota or policy moved bulk |
| `session.migrate` | Interactive path change |
| `mitm.reject` | AEAD/auth failure (security signal) |
| `quota.soft` / `quota.hard` | Backend limits |

---

# Chapter 9 — Current Scheduling

## 9.1 LIVE

- Hybrid work-stealing style scheduler on Go M:P:G  
- Priority queues + **ShardedQueue**  
- Submit / SubmitAndWait  
- Backpressure via config  
- Known flaw: **no anti-starvation aging** (AUDIT NEW-1)

## 9.2 MOCK path scheduling (data plane)

Separate from task scheduler:

| Class | Policy |
|-------|--------|
| Interactive (RDP input/framebuffer critical) | Lowest RTT healthy path; optional redundant send under loss |
| Bulk (drive redirect, file, update) | Weighted spray across paths under quota headroom |
| Control (FJP, rekey, health) | Highest priority, small messages, all paths or dedicated |

Scheduler inputs: RTT, loss, jitter, quota remaining, thermal/power (if real probes), policy weights from KPDE.

---

# Chapter 10 — Current Networking

## 10.1 LIVE underlay transports

| Transport | Status |
|-----------|--------|
| TCP | LIVE |
| UDP | LIVE |
| TLS | LIVE wrapper |
| UDS | LIVE |
| SOCKS5 | LIVE proxy pieces |
| HTTP/1.1 proxy bits | LIVE |
| QUIC | **STUB** (`transport/future`) |
| HTTP/3, WS | STUB interfaces |

## 10.2 LIVE tunnel layer

- Client-oriented tunnel dial, session, channel, reconnect policy  
- Reliability helpers  
- Registry  
- **No** production FSC  
- **No** multipath bond  
- BandwidthLimit field exists; policy engine ABSENT  

## 10.3 LIVE AHOE (`hotspot` package) — do not confuse

- Overlay sessions, QoS scores, migration state machine  
- Migration **simulates** success in places  
- Probes largely fake  
- Email verification misplaced  
- **Single active interface mindset; no multipath**  
- Name collision with Constitution Fabric Hotspot  

## 10.4 Target networking stack (MOCK — no vendor tunnels)

```
App → Fabric Proxy (TCP accept)
    → Session Classifier
    → Path Scheduler
    → FSC frames (AEAD)
    → Underlay UDP or TCP sockets (stdlib net)
    → Backend Fabric Node
    → Local dial to service (RDP host etc.)
```

Reverse presence:

```
Edge/Node → outbound Dial to peer or rendezvous
         → FSC
         → accept work
```

Rendezvous (optional MOCK): a Fabric Node with public IP acts only as **presence broker** (still Fabric protocol, not Cloudflare).

## 10.5 Explicit non-dependencies

| Forbidden as core dependency | Allowed |
|------------------------------|---------|
| WireGuard kernel/userspace product | Stdlib `crypto/*`, `net`, `golang.org` only if constitution later amends |
| cloudflared | — |
| frp / rathole / tailscale | — |
| OpenMPTCProuter / Speedify | — |
| Wi‑Fi WPA supplicant integration for auth | Reading OS routing table as underlay hint only |

---

# Chapter 11 — Current Knowledge Engine

## 11.1 LIVE structure

`knowledge` + subpackages:

- `store` — in-memory knowledge store  
- `rule` — rule engine  
- `policy` — static/dynamic/security/routing/resource/emergency policies  
- `decision` — decision pipeline  
- `conflict` — conflict resolver  
- `experience` — experience DB  

## 11.2 MOCK policies for Hotspot

| Policy | Purpose |
|--------|---------|
| `PathSelectionPolicy` | Weights for RTT/loss/cost |
| `QuotaShiftPolicy` | Soft/hard thresholds → shift |
| `SecurityFailClosed` | Auth failure → drop path |
| `InteractivePriority` | Never starve RDP class |
| `BackendAdmission` | Which nodes may join pool |

---

# Chapter 12 — Current Digital Twin

## 12.1 LIVE (`twin`)

- `DigitalTwinEngine`  
- Models: Link, Flow, Session, Transport, Overlay, Resource, Capability  
- Graph of nodes/edges  
- History + trends  
- Prediction + simulation engines  
- Confidence scoring (known: can go negative — audit finding)

## 12.2 MOCK use for Hotspot

Twin simulates multipath RTT skew and reorder buffer sizing **before** production config changes. Never blocks live FSC.

---

# Chapter 13 — Current ML

## 13.1 What exists (LIVE frameworks, not trained production models)

| Engine | Package | Nature |
|--------|---------|--------|
| FGTGE genomes | `genome` | Flow/transport “genome” learn/promote/select/rollback |
| ICEE | `icee` | Intent classification, recommendations from thresholds/experience |
| Experience | `knowledge/experience`, ICEE | Observation stores |

[Certain] These are **engineered heuristics + state machines**, not large-scale ML training pipelines. Do not claim “AI tunnel” publicly without benchmarks.

## 13.2 MOCK ML role

- Advise path weights from history  
- Never sole authority over security decisions  
- Genome promotion requires confidence gates already sketched in tests  

---

# Chapter 14 — Current Testing

## 14.1 LIVE

- ~83 test files, ~25k LOC tests  
- Package unit tests widespread  
- Some integration: transport localhost echo, cross-subsystem tests, orchestrator tests  
- Race runs historically flaky/timeout risk on Windows  

## 14.2 Constitution test law (binding going forward)

| Level | Required for Hotspot phases |
|-------|-----------------------------|
| Unit | Handshake state machines, AEAD frames, quota math |
| Integration | Real `net.Listen` / `net.Dial` localhost multipath |
| Trial | Real underlay + real RDP client ≥ 30 min |
| Chaos | Kill path mid-session; inject delay/loss |
| Security | Active MITM proxy attempt must fail closed |
| Stress | 8h soak; 10–12 path fanout CPU/memory bounds |

**Simulated success = test failure** for data-plane claims.

---

# Chapter 15 — Optimization Rules

1. Measure before optimize (Phase 19 discipline).  
2. Hot path: pooled buffers, minimal alloc, no reflection.  
3. Interactive latency > bulk throughput when in conflict.  
4. Reorder buffer bounded by time, not infinite memory.  
5. Crypto: ChaCha20-Poly1305 is software-friendly; prefer it over AES-GCM unless AES-NI proven better on target.  
6. Avoid TCP-over-TCP; prefer FSC-over-UDP with TCP underlay fallback.  
7. Cognitive loops must have time budgets; never block FSC.  
8. No optimization that weakens auth or enables plaintext fallback.

---

# Chapter 16 — 18.6 → 18.12

[Likely] Numbering in project history is uneven. Below is the **constitution-aligned map** of what 18.x meant / should mean. Items not in tree stay MOCK.

| Slot | Theme | Status in tree | Constitution action |
|------|-------|----------------|---------------------|
| 18.0 | RC governance / docs | LIVE docs | Keep |
| 18.1 | CCF cognitive fabric | Partial / design-heavy | Freeze expansion |
| 18.2 | AHOE | LIVE misnamed | Rename; do not call product Hotspot |
| 18.3 | Digital Twin | LIVE | Advisory only |
| 18.4 | ICEE | LIVE | Advisory only |
| 18.5 | FGTGE genome | LIVE | Advisory only |
| 18.6 | Release gates / risk | LIVE docs | Keep |
| 18.7 / 18.7.1 | Runtime Orchestrator | LIVE `orchestrator` | Use to wire Hotspot components later |
| 18.8 | Deep audit / fixes | LIVE audit files | Track defects |
| 18.9 | Integration tests push | Partial | Expand for FSC |
| 18.10 | **Nexus v0: NJP + Anchor + single FSC + NPM enable/disable + single UX endpoint** | ABSENT | Track A core product start |
| 18.11 | **Nexus multipath + quota shift + real probes + kill-path chaos** | ABSENT | After 18.10 |
| 18.12 | **App vertical slice (RDP-class) + SCC-1 MITM suite + soak** | ABSENT | After 18.11 |

**Binding direction doc:** `docs/ROADMAP_DUAL_TRACK.md` (Track A full ladder + Track B Ω.1–Ω.6).  
If older notes used 18.6–18.12 for other names, **ROADMAP_DUAL_TRACK + this file win**.

---

# Chapter 17 — Release Candidate

## 17.1 Declared

- Version: `0.1.0-rc.1`  
- Gates: mixed PASS / CONDITIONAL / FAIL historically (docs improved; benchmarks not executed; ops not validated)  
- Final evaluation docs say: **do not ship as production product**

## 17.2 Constitution RC rule

An RC that claims Fabric Hotspot capabilities **must** include:

1. FJP mutual auth  
2. FSC encryption with MITM test  
3. ≥3 overlapping paths  
4. One real application proxy path (RDP or TCP echo under RDP-like load)  
5. Chaos kill-path test  
6. No simulated migration success  

Current `0.1.0-rc.1` is an **RC of the framework**, not of the Hotspot product.

---

# Chapter 18 — Ω Research (Omega)

## 18.0 Dual-track status

Ω is **Track B** — independent of Track A shipping. RC can ship without Ω complete.  
See `docs/ROADMAP_DUAL_TRACK.md` §6 for full Ω.1–Ω.6 stage table and kill criteria.

## 18.1 Omega questions

1. Can a fully self-owned Fabric protocol achieve **SCC-1** security and superior **private-path** performance without vendor tunnels and without trusting Wi‑Fi?  
2. Does Fabric have an **irreducible primitive** (like Commit / Process / Pod / Actor)?  
3. Is **Decision Integrity** (or a better invariant) a true foundation — or only good engineering hygiene already available elsewhere?

## 18.2 Omega stages (official)

| Stage | Goal | Kill if |
|-------|------|---------|
| **Ω.1** Invariant | Accept or replace Decision Integrity | Properties already = standard audit logs |
| **Ω.2** Primitive | One primitive with algebra sketch | Reducible to Pod/Actor/Workflow/Path in one paragraph |
| **Ω.3** Mathematics | Types, composition, refinement | Rename-only of existing calculi with no new content |
| **Ω.4** Execution semantics | Small-step/big-step for runtime | Equivalent to actor semantics with no distinction |
| **Ω.5** Runtime calculus | Laws (safety, congruence, rekey/migrate) | No laws |
| **Ω.6** Formal comparison | vs K8s, Ray, Temporal, actors, MDP, CF/TS/ngrok | Difference is “Go monorepo” |

## 18.3 Candidate invariant — Decision Integrity (NOT accepted)

Every runtime decision should be: explainable, evidence-backed, reproducible, reversible, continuously improvable.  
**Status: CANDIDATE only.**

## 18.4 Missing primitive (highest priority)

Fabric still has **no proven equivalent** to Git→Commit, OS→Process, K8s→Pod, Actors→Actor.  
Working candidates (all unproven): Decision, Path, Genome, Evidence, Nexus Membership, Fabric Commitment.  
Ω.2 kills weak ones.

## 18.5 Transformation candidate — Decision-Native Transport (DNT)

If theory works: every adaptation of the fabric (join, path add/drop, schedule, quota shift, rekey, migrate) is a **Decision** object; data plane cannot change disposition without one.  
If theory fails: ship high-quality self-owned Nexus fabric without theory marketing.

## 18.6 Engineering hypotheses (still valid)

| ID | Hypothesis | Status |
|----|------------|--------|
| H1 | Custom FSC over UDP can beat multi-tenant edge latency on private path | Unproven |
| H2 | Multipath spray helps bulk without destroying interactive if sticky | Unproven |
| H3 | 10–12 backends help quota/IP more than raw bandwidth | [Likely] |
| H4 | Removing Wi‑Fi from trust chain eliminates a MITM class | [Certain] if FSC correct |
| H5 | Algorithmic optimization (bandits/EWMA/PID) without trained models suffices | Unproven |

## 18.7 Omega non-goals

- Replace global CDN anycast (accept CF win there).  
- Invent new public-key math.  
- Depend on WireGuard/ngrok/Tailscale/cloudflared for “security by brand.”  
- Claim novelty from package count.

## 18.8 Research method (binding)

Self-critique: K8s / Ray / Temporal / planners / actors / MDPs / CF–Tailscale–ngrok.  
Multi-expert simulated review before promotion.  
Prefer rejection. Web/SOTA informs constraints; implementation remains Fabric-owned.

---

# Chapter 19 — Future Research

Priority order:

1. FSC handshake formal notes + test vectors  
2. Multipath reorder under RTT skew (phone-class jitter)  
3. Carrier NAT keepalive without vendor tunnels  
4. RDP traffic classification without DPI privacy leak  
5. Backend quota signals (agent on VPS)  
6. Optional post-quantum hybrid KEM (later)  
7. Formal verification of join state machine (TLA+ optional)  
8. Side-channel review of pure-Go AEAD usage  

Explicitly deprioritized until vertical slice works: genome evolution spectacle, twin graph cosmetics, more documentation phases without code.

---

# Chapter 20 — Coding Standards

## 20.1 Language and module

- Go 1.26.3+  
- Module `github.com/fabric/fabric-runtime`  
- `gofmt`, `go vet`, `go test`  
- Prefer stdlib; any new dependency = constitution amendment in this file  

## 20.2 Package rules

- No circular imports  
- `api` wires; leaf packages stay pure  
- Hot path packages: `transport`, future `fsc`, `tunnel`, `scheduler`, `memory`  
- Cognitive packages must not import FSC internals in ways that create cycles  

## 20.3 Security coding

- No `InsecureSkipVerify` in production paths  
- No XOR sealing  
- Constant-time compare for secrets (`crypto/subtle`)  
- Check all `rand.Read` errors  
- Zeroize sensitive buffers where practical  
- Fail closed  

## 20.4 Concurrency

- Document lock order  
- Prefer `context.Context` from parent (no silent `Background` on hot paths)  
- No simulated success when hooks missing  

## 20.5 Testing standards

- Table-driven unit tests  
- Race-sensitive code tested with `-race` where platform allows  
- Integration tests use real localhost ports  
- Golden test vectors for FSC handshake  

## 20.6 Documentation standards

- Every public Go symbol has doc comment  
- README matches reality  
- This `mockup.md` updated when architecture decisions change  
- MOCK vs LIVE tags required for new claims  

## 20.7 Naming

| Avoid | Prefer |
|-------|--------|
| Calling AHOE “the Hotspot product” | Overlay Continuity Engine |
| WireGuardCompat mode | (forbidden) |
| UnlimitedBandwidth | QuotaShiftPolicy |
| Mock success in production code | Explicit error / skipped |

---

# APPENDIX A — Layer Mockups (detail store)

## A.1 Fabric Nexus Control Plane (MOCK) — built from scratch (not AHOE)

```
Components:
  NexusAnchor
  MembershipStore
  PoolDirectory
  TicketIssuer
  PolicyEngine (KPDE bridge)
  NPM control (enable/disable/policy push)

Messages:
  JoinHello | JoinChallenge | JoinAuth | JoinGrant | JoinLeave
  PoolUpdate | TicketRenew | AnchorRotate
  NexusEnable | NexusDisable

UX:
  one target: nexus://localhost  OR  nexus://<one-domain>
  internal: N FSC paths (invisible to user)
```

## A.2 Fabric Secure Channel (MOCK)

```
Frame:
  version | path_id | session_id | epoch | seq | type | aead(ciphertext+tag)

Handshake (sketch):
  1. ephemeral X25519 exchange
  2. identity signatures over transcript
  3. HKDF → send/recv keys
  4. AEAD confirm
  5. rekey on byte/time threshold
```

## A.3 Multipath + Quota (MOCK)

```
QuotaController:
  soft_limit_bytes, hard_limit_bytes, period
  on_soft: stop new bulk on node; drain existing
  on_hard: migrate affinity; alert

PathScheduler:
  select(class, paths[]) -> path | pathset
```

## A.4 Application adapter (MOCK)

```
TCPProxy:
  listen 127.0.0.1:3389 (example)
  open FabricSession
  map TCP stream <-> FSC stream frames
  class = Interactive for RDP-like ports (configurable)
```

## A.5 Security test mockup (MOCK plan)

```
TestMITM:
  attacker TCP/UDP proxy between edge and node
  attempt: drop, replay, modify, splice
  expect: session closes or path down; zero plaintext app bytes recovered
```

---

# APPENDIX B — Mapping existing code → constitution

| Existing | Keep as | Action |
|----------|---------|--------|
| `transport` | L2 underlay | Keep; add only raw sockets for FSC |
| `tunnel` | L6 session base | Extend; do not replace with vendor VPN |
| `hotspot` AHOE | Overlay continuity | Rename package conceptually; strip email to security |
| `router` | Feed path scores | Wire to PathScheduler |
| `distributed` | Backend membership | Reuse ideas for pool |
| `security` | Identity/ZT | Replace weak sealing; host FSC keys |
| `control` | Unified API surface | Add nexus/session/pool + NPM enable/disable routes |
| `genome`/`twin`/`icee` | Advisory (Track A continuous; no freeze of runtime, freeze novelty theater) | Align with Decision candidate cheaply (log evidence) |
| `transport/future` QUIC | Optional underlay | Implement Fabric-owned or keep unused; not required if FSC-over-UDP exists |

---

# APPENDIX C — Phase roadmap (constitution execution)

**Authoritative dual-track detail:** `docs/ROADMAP_DUAL_TRACK.md`

### Track A (engineering — do not freeze)

```
18.6 Truth & seam cleanup (AHOE→overlay rename plan, README honesty, debt hygiene)
18.7 Orchestrator hardening (no fake success)
18.8 Observability production path
18.9 Transport honesty (FSC-over-UDP design or real underlay; kill stubs)
18.10 Nexus v0 (NJP + Anchor + single FSC + NPM enable/disable + one UX endpoint)
18.11 Nexus multipath + quota shift + chaos
18.12 App vertical slice + SCC-1 MITM + soak
→ RC → Debug → Optimize (continuous) → Production
```

### Track B (Ω — parallel)

```
Ω.1 invariant → Ω.2 primitive → Ω.3 math → Ω.4 semantics → Ω.5 calculus → Ω.6 comparison
```

Done definition (engineering): Nexus demo checklist + SCC-1 green on real underlay.  
Done definition (theory, optional): irreducible primitive surviving red-team.  
No WireGuard product. No Wi‑Fi auth. No simulated success. No novelty marketing without Ω.

---

# APPENDIX D — Confidence index for this document

| Claim | Tag |
|-------|-----|
| Inventory of packages and RC version | [Certain] |
| QUIC is stub | [Certain] |
| AHOE ≠ Fabric Nexus product | [Certain] |
| Fabric is not yet novel theory | [Certain] |
| No vendor tunnel deps in go.mod | [Certain] |
| Dual track is correct org move | [Likely] |
| Custom FSC can meet SCC-1 if implemented correctly | [Likely] |
| Decision Integrity is final invariant | [Guessing] |
| Irreducible primitive exists | [Guessing] |
| Can beat CF global edge | [Certain] no — wrong goal |
| Multipath always increases RDP quality | [False if mis-scheduled] |

---

# APPENDIX E — Amendment log

| Date | Change |
|------|--------|
| 2026-07-26 | Initial constitution + mockup store created from codebase inventory + product constraints (custom hotspot, no vendor tunnels, no Wi‑Fi trust, multi-backend overlapping tunnels). |
| 2026-07-26 | **Direction lock:** dual Track A/B; rename Hotspot→**Nexus**; AHOE→overlay continuity; Decision Integrity = candidate only; primitive hunt = Ω #1; NPM = Nexus control channel; single-connection UX; ML = algorithms not model product; surpass = multi-axis not slogan; novelty unproven. Authority: `docs/ROADMAP_DUAL_TRACK.md`. |
| 2026-07-26 | **Mock cleanup:** Replaced 11 fake-"ok" control stubs with real handlers or honest errors (WP1); plugin signature verification now compares HMAC (WP2); ConfigProtector Seal/Open uses AES-256-GCM instead of XOR (WP2); resilience simulated-success branches removed (WP3); federation/leader/node-lifecycle wired to real SyncTransport (WP4); hotspot migration returns honest error (WP5). |
| 2026-07-26 | **Mock cleanup round 2:** 9 control stubs replaced with real implementations (config.diff/preview, transport.list, tunnel.list, router.routes/policies, plugin.status, config.rollback/import); 4 kept as honest errors (plugin.start/stop/reload, lifecycle.restart). WP4: federation simulate fail → honest fail; node_lifecycle simulate fail → honest fail; authTransport wired into subsystems (no longer discarded). Leader election local-priority fallback remains for nil-transport edge case. |

---

**End of mockup.md**

This file is the mockup store. Implementation work must update LIVE/MOCK tags here in the same change set as code. Direction work updates `docs/ROADMAP_DUAL_TRACK.md` first, then this file.
