# Deep Research: Fabric Tunnel × Hotspot × Multi-VPS — Where We Actually Are

**Date:** 2026-07-26  
**Version under review:** `0.1.0-rc.1`  
**Method:** Code inventory + keyword proof + external SOTA research (2025–2026 sources)  
**Standard:** Product goal first, framework theater second

---

## 0. Uncomfortable answer first

**You do not have a tunnel product yet. You have a cognitive transport *framework skeleton* that claims 18 phases complete, while the path that moves RDP bytes from a phone hotspot through 10–12 VPS instances does not exist.**

[Certain] From static analysis of this repo:

| Claim in docs | Reality in code |
|---|---|
| "Faster than Cloudflare, as secure as Cloudflare" | No measured baseline. No Cloudflare comparison. No production crypto path (AES-GCM is a comment; sealing is XOR in pluginsec). |
| "Hotspot layer between RDP and phone" | `hotspot/` is Adaptive Hotspot Overlay Engine (AHOE) — session continuity across interfaces. **Not** phone-hotspot tethering, **not** RDP-aware, **not** multi-tunnel fan-in. |
| "10–12 VPS via one hotspot" | Zero multi-VPS bonding, zero bandwidth quota shift, zero reverse-edge mesh. |
| "RDP complete speedrun through hotspot" | Zero RDP references in `pkg/` or `docs/`. |
| "QUIC transport complete" | QUIC is **interfaces only** in `transport/future/` — README lies. |
| "go.mod stdlib only" | True — and that is why there is no real QUIC/WireGuard. |
| "go.sum" | **Missing.** Build reproducibility broken. |
| "Migration works" | `hotspot/session.go` **simulates** migration success. |

**Readiness for your stated product goal: ~8–12%.**  
**Readiness as a general runtime framework: ~40–50% (unit-tested, not product-validated).**  
**Readiness to beat Cloudflare Tunnel: 0%.**

If you keep building more "cognitive" packages (genome, twin, icee, knowledge buses) before a single reverse tunnel carries real RDP frames over a phone hotspot, you will finish a beautiful architecture document and still have no product.

---

## 1. Where the codebase actually stands (inventory)

### 1.1 Size and shape

| Metric | Value | Confidence |
|--------|-------|------------|
| Source `.go` (non-test) | **173 files / ~64,816 LOC** | [Certain] |
| Test `.go` | **83 files / ~24,989 LOC** | [Certain] |
| Docs `.md` | **~14,500 LOC** | [Certain] |
| Top-level packages under `pkg/runtime` | **30** | [Certain] |
| Module | `github.com/fabric/fabric-runtime`, Go 1.26.3 | [Certain] |
| External deps | **None** (`go.mod` empty beyond module line; **no go.sum**) | [Certain] |
| Daemon | `cmd/fabricd/main.go` (~158 lines), flag-driven subsystem enable | [Certain] |
| Git history | 5 commits; initial dump → docs move → orchestrator → cleanup → integration tests | [Certain] |

### 1.2 What is real (moves or manages real network objects)

| Layer | Package | What works | What does not |
|-------|---------|------------|---------------|
| Transport | `tcp`, `udp`, `tls`, `uds`, `socks5`, `http11` | Dial/Listen wrappers, SOCKS5 proxy path, TLS wrap | No production-grade HTTP/2, no real QUIC |
| Transport future | `transport/future` | Interface stubs for QUIC/HTTP3/WS | Explicitly **"STUB INTERFACES ONLY"** |
| Tunnel | `tunnel` | Client tunnel Dial state machine, sessions, channels, reconnect policy, multiplexer scaffolding | No reverse-server edge, no multi-path, no WireGuard/Noise crypto, BandwidthLimit field unused as policy |
| Router | `router` | Route registry, selection, fallback engine with backoff | Scores routes, not bonded paths; no VPS pool |
| Hotspot (AHOE) | `hotspot` | Overlay session abstraction, QoS scoring math, migration state machine, email verifier (misplaced) | **No real probes**, migration **simulated**, single-interface active only, **no multipath/bonding**, name does not match product intent |
| Resilience | `resilience` | Circuit breaker, health monitor, recovery scaffolding | Some paths fake success when hooks missing |
| Distributed | `distributed` | SWIM membership, TCP transport for membership | Not a data-plane tunnel mesh |
| Control | `control` | REST-ish management server | Multiple endpoints return **not implemented** (transport.list, tunnel.list, router.routes, config.rollback, …) |
| Security | `security` | RBAC/ABAC scaffolding, threat model docs | No real secret store, plugin crypto is XOR, no audit signing |
| Cognitive extras | `genome`, `twin`, `icee`, `knowledge/*` | Large type systems + unit tests | **Not on the critical path for RDP-over-hotspot** |

### 1.3 What "hotspot" means in *this* repo vs what *you* mean

| Your language | Repo meaning | Industry meaning |
|---|---|---|
| Phone as hotspot; RDP network rides through it | AHOE: switch overlay session between network interfaces with QoS | Phone tethering / USB/Wi-Fi AP sharing uplink |
| 10–12 tunnels via one hotspot | Not implemented | Multi-connector / multi-WAN bonding to one egress IP |
| Unified API like multi-model LLM gateway | Not implemented | Control plane that fans out to N backends with health + quotas |

[Certain] Your own `docs/HOTSPOT_REVIEW.md` already admits:

- No multipath simultaneous use — "architecture would need redesign"
- Thermal/power probes are software fakes (35°C, AC power)
- Bandwidth estimator never gets real samples in normal operation
- Email verification does not belong in hotspot
- **Removal of AHOE leaves tunnel/router/resilience unchanged**

That last point is lethal: AHOE is optional theater relative to the existing stack. Your product needs AHOE to become the *primary* data-plane coordinator, not a sidecar state machine.

### 1.4 Phase map vs product value

Docs claim Phases 1–18 complete. Mapping to **product value for RDP/hotspot/multi-VPS**:

| Phase theme | Framework value | Product value for your aim |
|---|---|---|
| 1 Kernel (scheduler, memory, config) | Medium | Low until hot path is real |
| 2 Transport | High (TCP/TLS/SOCKS) | Medium — missing QUIC is critical |
| 3 Tunnel | High scaffolding | Medium — no reverse edge, no crypto |
| 4 Router | Medium | Low without path bonding |
| 5–6 Optimize / Knowledge | Speculative | Near zero for v1 product |
| 7 Resilience | Medium | Medium if wired to real probes |
| 8 Orchestration | Low | Low |
| 9 Distributed | Medium for membership | High **if** reused as VPS pool control plane |
| 11 Security Zero Trust | Medium docs | Low until real crypto + identity |
| 12–15 Plugin/control/obs/deploy | Medium | Medium later |
| 16 Platform/hardware | Unwired | Needed for phone thermal later |
| 17–18 Audit/docs/governance | Process | Zero bytes moved |
| **Missing entirely** | — | Reverse edge, multipath bond, VPS quota shift, RDP optimization, phone NAT survival |

---

## 2. Your target architecture (restated without marketing)

### 2.1 Functional requirements (from your message)

1. **Tunnel faster than Cloudflare Tunnel** (throughput + latency for your workload, not marketing).
2. **Security at least Cloudflare-class** (outbound-only origin, modern crypto, identity, least privilege).
3. **Hotspot layer** between **RDP endpoint** and **phone uplink** so the phone’s “hotspot-style” path carries the full RDP network without “ending” the phone’s network model (i.e. phone remains the access fabric / NAT edge).
4. **Overlapping tunnel** — multiple logical tunnels / sessions stacked or bonded over the same physical uplink.
5. **RDP speedrun** = full available bandwidth for interactive + bulk (download/upload) without artificial per-tunnel caps; if one VPS hits limit, **shift instance** to another.
6. **10–12 VPS** connected through **one** phone hotspot fabric — analogous to a **unified API gateway over many model backends**.

### 2.2 Implied non-functional requirements (you did not say these; they are forced by physics)

| Constraint | Why it matters |
|---|---|
| Phone uplink is the bottleneck | Aggregating 12 VPS **cannot** exceed phone WAN capacity. Multi-VPS helps **quota, geo, IP reputation, CPU, ports** — not magic bandwidth beyond the radio. |
| Carrier CGNAT + UDP policy | Outbound-only reverse tunnels required; QUIC preferred; TCP fallback mandatory. |
| RDP hates jitter + reordering | Bonding without reordering buffer destroys interactivity; need latency-aware scheduling, not dumb striping. |
| "No limits" is illegal as a product claim | Every VPS has fair-use/bandwidth caps; design **quota-aware shift**, not infinite free bandwidth. |
| Single hotspot = single radio failure domain | Multi-VPS does not fix phone radio drop; need session continuity + optional second uplink later. |

[Certain] Physics: if the phone has 40 Mbps down / 10 Mbps up, twelve 1 Gbps VPS cannot give you 120 Gbps to the RDP client. Multi-VPS is for **capacity pooling of *server-side* limits and paths**, not for inventing radio bandwidth.

---

## 3. State of the art (2025–2026) — what exists, what does not

### 3.1 Cloudflare Tunnel (the thing you want to beat)

**Architecture (verified from CF docs + reverse engineering writeups 2025–2026):**

```
Client → Cloudflare Edge (global PoP) → QUIC/HTTP2 pool ← cloudflared (outbound-only) → Origin
```

| Property | Cloudflare behavior | Implication for you |
|---|---|---|
| Direction | Origin dials **out** (no inbound ports) | You must do this on phone/NAT |
| Transport | QUIC UDP/7844 preferred; HTTP/2 TCP/443 fallback | QUIC stubs in Fabric = non-starter |
| HA | 4 edge connections per connector; replicas share tunnel ID | Edge does geo-closest replica pick; **not** full LB |
| Multi-VPS | Multiple connectors same tunnel = availability + rough distribution | **Not** weighted LB, not session affinity, not canary — use CF Load Balancing for that |
| Protocols | HTTP + TCP/UDP (SSH/RDP/SMB via private net / WARP) | RDP works but through their edge policies |
| Security model | Edge terminates TLS, Access policies, no origin public IP | Your "as secure" bar is high: crypto + identity + outbound-only + no credential sprawl |
| Speed | Optimized global anycast + kernel/userland path | Beating CF **globally** is near-impossible; beating CF on **your private RDP path** (direct VPS, no shared edge tax) is plausible |

[Likely] You can beat Cloudflare on **private RDP latency/throughput** by avoiding their multi-tenant edge and going **phone → bonded reverse tunnels → your VPS egress** with WireGuard/QUIC multipath. You cannot beat their **global edge DDoS + anycast** without becoming a CDN.

### 3.2 Bonding / multipath industry (this is your real competition)

| Platform | Model | Strength | Weakness for your use case |
|---|---|---|---|
| **OpenMPTCProuter** | MPTCP + VPS relay (self-host) | True bandwidth aggregation; free | UDP ~1/10 TCP; master-WAN boot fragility; needs kernel MPTCP |
| **Speedify** | Bonding VPN, multi-socket per link | Easy; Speed/Redundant modes; Pair&Share phones | Hosted servers; not self-host multi-VPS control; not RDP-specialized |
| **Peplink SpeedFusion** | Per-packet WAN bonding + FEC | Best-in-class cellular bonding | Hardware/license cost; not a DIY 12-VPS software fabric |
| **Dejero** | Per-packet "blending" | Low overhead 8–20%; broadcast-grade | Enterprise price |
| **Bondix** | Software bonding on commodity routers | Cheaper than Peplink | Still router-centric |
| **IETF QUIC Multipath** (draft-ietf-quic-multipath-19, 2026) | Multiple paths one QUIC connection | Future standard for app-level multipath | Not finished product; scheduling left to app |
| **Hydra-style multi-path tunnels** (2026 writeups) | Split streams across multi-homed ISPs | Resilience + anti-traffic-analysis | Needs multi-homing; phone is usually single uplink |
| **frp / rathole** | Reverse proxy tunnel | Simple multi-port reverse | No bonding; single path; weaker security defaults |
| **WireGuard + multi-peer / MLVPN / Glorytun** | UDP VPN multipath | Low overhead crypto | You must build scheduler + reordering |

### 3.3 What "novel" still means in 2026

Already solved (do **not** reinvent):

- Outbound reverse tunnels (cloudflared, frp, rathole, tailscale)
- Single-link session continuity (QUIC connection IDs)
- Multi-WAN bonding (Speedify, OMR, Peplink)
- Multi-connector HA (Cloudflare replicas)

**Still weakly solved together** — this is your actual novelty window:

1. **Phone as first-class fabric edge** (not just "another WAN") with carrier-NAT survival, radio-aware scheduling, thermal/power, and hotspot-mode semantics.
2. **Many reverse tunnels → one logical fabric** with **VPS quota/limit-driven instance shift** (like an LLM gateway routing across model backends by capacity).
3. **RDP-aware scheduling** (interactive frames high priority, clipboard/file bulk on scavenger paths, FEC optional under loss).
4. **Overlapping tunnels** = control plane that presents **one unified API/session** over N cryptographic paths, not N user-visible tunnels.
5. **Self-hosted multi-VPS bonding without kernel MPTCP dependency** (userspace multipath QUIC or userspace striping over WireGuard) for Windows RDP hosts + Android/iOS phone edge.

[Likely] Combining (1)+(2)+(3) in one open runtime is still rare. Pure bonding or pure reverse-tunnel products exist; **RDP-optimized multi-VPS quota fabric over phone hotspot** is the product-shaped hole.

---

## 4. Target novel architecture: **Fabric Hotspot Multipath Tunnel (FHMT)**

Name the product architecture clearly so the cognitive framework stops eating the roadmap.

```
                         ┌─────────────────────────────────────────┐
                         │         UNIFIED FABRIC API              │
                         │  (one session ID, one policy, N paths)   │
                         └─────────────────┬───────────────────────┘
                                           │
                    ┌──────────────────────┼──────────────────────┐
                    │                      │                      │
                    ▼                      ▼                      ▼
             Path Scheduler          Reorder/FEC buffer     Quota Controller
             (latency/loss/          (RDP-safe)             (per-VPS limits →
              cost weights)                                   instance shift)
                    │                      │                      │
        ┌───────────┴──────────┬───────────┴──────────┐           │
        ▼                      ▼                      ▼           │
   Tunnel-A (WG/QUIC)    Tunnel-B (WG/QUIC)    Tunnel-K (WG/QUIC)  │
   → VPS-1               → VPS-2               → VPS-12 ◄─────────┘
        │                      │                      │
        └──────────────────────┼──────────────────────┘
                               │  all paths share ONE physical uplink
                               ▼
                    ┌──────────────────────┐
                    │  PHONE HOTSPOT EDGE  │
                    │  (NAT, radio QoS,    │
                    │   keepalive, thermal)│
                    └──────────┬───────────┘
                               │ carrier WAN
                               ▼
                    ┌──────────────────────┐
                    │   RDP CLIENT WORLD   │
                    │  (or RDP Host side)  │
                    └──────────────────────┘
```

### 4.1 Critical design choices (non-negotiable)

| Decision | Choice | Why | Rejected alternative |
|---|---|---|---|
| Origin exposure | **Outbound-only** reverse tunnels from phone/host | Beats firewall/CGNAT; matches CF security property | Opening 3389 to internet |
| Crypto data plane | **WireGuard (Noise) or QUIC-TLS1.3** | CF-class crypto; audited primitives | Custom XOR, homebrew TLS |
| Multipath | **Userspace multipath** over N WG/QUIC sessions | Works on Windows/Android without kernel MPTCP | Kernel MPTCP only (OMR path) |
| Bonding mode | Dual: **Interactive** (lowest-latency path + FEC) and **Bulk** (stripe across healthy paths) | RDP needs both | Pure stripe (destroys RDP) or pure failover (wastes capacity) |
| Multi-VPS role | **Quota + IP + geo pool**, not infinite bandwidth | Physics of phone radio | "12 VPS = 12× speed" fantasy |
| Control plane | Unified session API (your "multi-model gateway" analogy) | Operators see one fabric | Per-VPS manual tunnels |
| Hotspot package | Rename/repurpose AHOE into **Phone Edge Controller** | Align code with product | Keep misleading "hotspot" as interface-scorer only |

### 4.2 Data path (RDP speedrun)

1. RDP TCP (or UDP if RDP-UDP) enters Fabric local proxy (SOCKS/TCP forward — you already have SOCKS5 pieces).
2. Session classifier tags flows: interactive / bulk / control.
3. Path scheduler picks path set:
   - Interactive: best RTT path, optional redundant send under high loss.
   - Bulk: weighted spray across paths under quota headroom.
4. Packets encrypted per-path; sequence numbers in fabric header for reorder.
5. VPS egress terminates fabric, forwards to RDP peer or internet as configured.
6. Quota controller tracks bytes/period per VPS; on soft limit → drain new bulk to next VPS; on hard limit → migrate session affinity.

### 4.3 Control path (10–12 VPS as unified backends)

Mirror LLM gateway patterns:

| Gateway concept | Fabric concept |
|---|---|
| Model endpoint | VPS tunnel endpoint |
| API key / model name | Fabric session + route policy |
| Rate limit / TPM | VPS bandwidth quota + connection cap |
| Fallback model | Failover path / next VPS |
| Load balancer | Path scheduler + health |
| Observability per model | Metrics per path/VPS |

### 4.4 Security bar ("as secure as Cloudflare")

Minimum checklist:

1. Outbound-only origin (no public 3389).
2. Noise/WireGuard or TLS1.3 with pinned keys — **not** XOR.
3. Short-lived node credentials; rotation.
4. Per-path identity; compromised VPS ≠ full fabric key.
5. Audit log integrity (HMAC/signing) — currently missing.
6. Control API auth + rate limit — currently weak/missing.
7. No tunnel credentials world-readable on shared hosts.

---

## 5. Gap analysis: current Fabric vs FHMT

| FHMT component | Current code | Gap severity | Effort |
|---|---|---|---|
| Outbound reverse tunnel server/edge | ClientTunnel dial only; type string mentions "reverse" | **CRITICAL** | L |
| Real QUIC | Interfaces in `future/` | **CRITICAL** | L (add quic-go or reimplement) |
| WireGuard / Noise crypto | XOR comment | **CRITICAL** | L |
| Multipath scheduler | Explicitly absent (HOTSPOT_REVIEW) | **CRITICAL** | L |
| Reorder buffer for multipath | None | **CRITICAL** | M |
| Per-VPS quota + instance shift | BandwidthLimit field only | **CRITICAL** | M |
| Phone edge (NAT keepalive, radio metrics) | Fake probes | **HIGH** | M |
| RDP-aware QoS | Zero RDP code | **HIGH** | M |
| Unified multi-VPS API | Control stubs | **HIGH** | M |
| Real interface probes | Defaults 0 latency / 0 loss | **HIGH** | M |
| Session migration real (not simulated) | Simulated success | **HIGH** | M |
| Prometheus / ops | Missing | MEDIUM | S |
| go.sum / real deps policy | Missing | MEDIUM | S |
| Cognitive genome/twin/icee | Large, off-path | **DISTRACTION** | Freeze |
| Email in hotspot | Implemented, wrong place | LOW | S move |

**Severity rule:** CRITICAL = product cannot exist without it.

---

## 6. Why previous research in this repo failed you

Existing `RESEARCH_FINDINGS*.md` files are mostly **offline MAPE-K / autonomic computing essays**. They do not:

- Measure cloudflared vs frp vs rathole vs WireGuard on RDP.
- Model phone CGNAT timeouts.
- Design multipath reordering for interactive protocols.
- Cost out 10–12 VPS bandwidth quotas.
- Challenge the "faster than Cloudflare" claim with a benchmark plan on the *same path*.

[Certain] `RESEARCH_FINDINGS.md` even labels itself **"Web Access: NOT VERIFIED"**. That is research cosplay.

---

## 7. Brutal product strategy

### 7.1 What you should stop

1. **Stop new cognitive packages** (genome evolution, twin graphs, ICEE recommendations) until data plane moves RDP.
2. **Stop claiming Phase 18 "complete" as product progress.** It is documentation + governance for a framework.
3. **Stop stdlib-only religion** if it blocks QUIC/WireGuard. CF does not ship stdlib-only. Ship audited deps with go.sum.
4. **Stop dual state machines** (overlay + tunnel) without a single real migration that switches a live TCP flow.

### 7.2 What you should start (single chunk, large phase)

One mega-phase: **Phase 20 — FHMT Vertical Slice** (name it whatever; do this first).

**Definition of Done (all required):**

1. Phone (or PC tethered to phone) runs Fabric edge agent.
2. Edge opens **N≥3** reverse tunnels to **N VPS**.
3. RDP client connects to local Fabric proxy; session works interactively.
4. Kill VPS-1 mid-session → session survives on remaining paths within target (e.g. <3s interactive glitch).
5. Soft-quota on VPS-2 → new bulk shifts to VPS-3 automatically.
6. iperf3 + RDP latency recorded; compared to bare phone and to cloudflared baseline on same phone.
7. Crypto is WireGuard or QUIC-TLS — no XOR.
8. No mock paths in the success criteria.

Anything short of that is still framework.

---

## 8. Roadmap (flaw → fix loops)

### Loop 0 — Truth reset (1–2 days)

| Flaw | Fix |
|---|---|
| README claims QUIC complete | Mark QUIC as stub; remove badge lies |
| go.sum missing | Decide deps policy; generate go.sum |
| Hotspot name mismatch | Document product vs AHOE; plan rename to `edge` or `phoneedge` |
| Success metrics undefined | Write SLO: RDP FPS stability, p95 RTT, failover RTO, aggregate goodput |

### Phase A — Vertical slice data plane (2–4 weeks if focused)

1. Reverse tunnel protocol (start with **rathole/frp-inspired** or WG + userspace mux — pick one, ship).
2. WireGuard or quic-go dependency + real crypto.
3. Local RDP/TCP proxy (extend SOCKS5/TCP forward).
4. Single path phone → 1 VPS → RDP working end-to-end.
5. Integration tests with **real localhost sockets** (you already have patterns in transport_test).

**Trial-and-error gate:** If RDP clipboard + drive redirect works for 30 min without disconnect on phone hotspot, pass.

### Phase B — Multi-path overlapping tunnels (2–3 weeks)

1. N parallel paths to N VPS.
2. Path health probes (RTT, loss, jitter) — replace fake 0/0/1.0.
3. Scheduler: interactive sticky + bulk spray.
4. Reorder buffer with bounded latency (critical for RDP).
5. Kill-path chaos tests.

**Gate:** 3 VPS; kill 1; RDP stays up; bulk goodput ≈ sum of remaining path capacities minus overhead (measure, don't assume).

### Phase C — Quota fabric / instance shift (1–2 weeks)

1. Per-VPS soft/hard quotas.
2. Shift policy (like model fallback).
3. Unified control API: list paths, quotas, force-shift, session map.
4. Metrics: bytes per VPS, shift events, path health.

**Gate:** Artificial 100MB soft cap on VPS-A triggers shift of new bulk to VPS-B without killing interactive session.

### Phase D — Phone edge hardening (1–2 weeks)

1. Aggressive UDP/TCP keepalives for carrier NAT.
2. Radio/signal hooks where OS allows; graceful degrade.
3. Thermal/power real probes or remove the feature until real.
4. Overlapping tunnel limits under single radio (CPU + radio queue).

**Gate:** Overnight idle RDP reconnect <5s; 8+ hour soak on real phone hotspot.

### Phase E — Security parity pass (parallel after A)

1. Key management + rotation.
2. Per-VPS compartmentalization.
3. Control plane authn/z + rate limit.
4. Audit signing.
5. Threat model update for multi-VPS credential theft.

### Phase F — Speed vs Cloudflare (only after B)

Benchmark matrix on **same phone, same VPS region**:

| Scenario | Metrics |
|---|---|
| Direct RDP over phone (baseline) | RTT, goodput, disconnects |
| cloudflared TCP to same VPS | same |
| Fabric single path | same |
| Fabric multipath 3 VPS | same + failover |

**Win condition:** Fabric multipath p95 interactive latency ≤ cloudflared **and** bulk goodput ≥ max(single path, cloudflared) under lossy radio.  
If you lose, publish why (edge tax vs reorder cost) and optimize — do not claim victory in README.

### Explicitly deferred (after product works)

- Genome / twin / ICEE expansion
- Plugin Wasm
- Full Zero Trust enterprise SSO
- Beating Cloudflare global anycast
- "Unlimited" bandwidth marketing

---

## 9. Flaw loops (continuous)

For every implementation chunk:

```
implement → real-device trial → measure → find flaw → fix → re-trial → stress → bug pass → mark done
```

**Never mark done on unit tests alone.** This repo already has high unit-test LOC with simulated migration and stub control APIs — that is how you get 18 phases and 0 product.

Known flaw seeds to attack early:

1. TCP-over-TCP meltdown if you nest poorly.
2. Reorder buffer exploding under path RTT skew (phone + far VPS mix).
3. Carrier NAT mapping drop killing all paths at once (shared 4-tuple fate).
4. VPS fair-use bans if you look like a tunnel farm.
5. RDP NLA/credssp breakage through broken proxies.
6. Clock skew breaking session tickets.
7. Head-of-line on single QUIC connection without multipath streams.

---

## 10. Confidence summary

| Statement | Tag |
|---|---|
| Repo is ~65k LOC framework with transports + tunnel scaffolding | [Certain] |
| QUIC is stub-only | [Certain] |
| Hotspot package is not phone-hotspot multi-VPS fabric | [Certain] |
| No RDP-specific code | [Certain] |
| Multi-VPS bonding / quota shift absent | [Certain] |
| Beating CF on private path is plausible; global edge is not | [Likely] |
| Userspace multipath WG/QUIC is right first architecture | [Likely] |
| Timeline 6–10 focused weeks to vertical multi-path demo for a small team | [Guessing] |
| Current cognitive packages help v1 product | [Certain they do not] |

---

## 11. Direct answers to your questions

### What is it (today)?

A Go monorepo **Fabric Cognitive Transport Runtime** — large, tested-in-unit, release-candidate-labeled framework. Tunnel + hotspot exist as **abstractions and state machines**, not as a phone→multi-VPS→RDP product.

### Why should it have been done (the product)?

Because Cloudflare Tunnel optimizes **global secure ingress**, not **your radio-limited, multi-VPS, RDP-interactive bonding**. The market hole is self-hosted multipath reverse fabric with quota-aware VPS pooling on consumer/phone uplinks.

### How can it be enhanced?

Not by Phase 19 benchmarks of the current framework. By **deleting scope**, shipping FHMT vertical slice, then multipath, then quota fabric, then measuring against cloudflared on the same phone.

### How far have we reached?

**Framework: mid-RC. Product: foundation materials only.**  
If the destination is "faster-than-CF, CF-secure, phone hotspot, 10–12 VPS, RDP speedrun," you are at the **blueprint + scaffolding** stage — not the speedrun stage.

---

## 12. Immediate next actions (priority order)

1. Accept this assessment or dispute with **measurements**, not feelings.
2. Freeze genome/twin/icee/knowledge expansion.
3. Open Phase A issue: **one reverse tunnel, real crypto, RDP through phone hotspot**.
4. Pick crypto stack (WireGuard-go vs quic-go) in 24h; stop debating.
5. Define 5 numeric SLOs for the vertical slice.
6. Run first real trial on actual phone + 1 VPS within one week of Phase A start.

---

## Sources (external research)

- [Cloudflare Tunnel availability / replicas / load balancers](https://github.com/cloudflare/cloudflare-docs/blob/production/src/content/docs/cloudflare-one/networks/connectors/cloudflare-tunnel/configure-tunnels/tunnel-availability/index.mdx)
- [Cloudflare Tunnel multi-VPS HA pitfalls](https://rahulr.cc/blogs/cloudflare-tunnel-on-multiple-vpses-ha-scaling-and-pitfalls)
- [Cloudflare Tunnel deep dive (QUIC, 4 connections, HA)](https://cloudsecop.net/en/blog/cloudflare-tunnel-deep-dive-guide/)
- [cloudflared architecture map](https://readoss.com/en/cloudflare/cloudflared/cloudflared-architecture-a-map-of-the-codebase)
- [IETF QUIC Multipath draft-19](https://www.ietf.org/archive/id/draft-ietf-quic-multipath-19.txt)
- [WAN bonding platforms review (SpeedFusion, Bondix, Speedify, OMR, Dejero)](https://www.waveform.com/guides/bonding-platform-review)
- [OpenMPTCProuter](http://www.openmptcprouter.com/)
- [Speedify how it works](https://support.speedify.com/article/273-how-speedify-works)
- [Hydra-style multi-path tunneling (2026)](https://medium.com/@instatunnel/defeating-traffic-analysis-implementing-hydra-style-multi-path-tunneling-3010654c8ee3)
- [Private service exposure architectures (cloudflared, WG, frp, rathole)](https://happyin.space/devops/tunnel-architecture/)

## Internal evidence

- `README.md`, `VERSION`, `go.mod`
- `docs/HOTSPOT_REVIEW.md`, `docs/ROADMAP.md`, `docs/FINAL_EVALUATION.md`, `docs/RESEARCH_FINDINGS*.md`
- `AUDIT_RESULTS_DEEP.md`
- `pkg/runtime/hotspot/*`, `pkg/runtime/tunnel/*`, `pkg/runtime/transport/future/*`, `pkg/runtime/control/control.go`
