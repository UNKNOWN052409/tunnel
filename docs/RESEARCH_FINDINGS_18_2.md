# Phase 18.2 — Adaptive Hotspot Overlay Engine (AHOE)
## State of the Art Research

**Status: NOT VERIFIED (offline research — web access unavailable)**

---

## 1. Overlay Networking

### Industry Approaches

- **VXLAN/GENEVE**: Data center overlay standards — L2 over L3 tunneling. Not suitable for consumer/WAN overlay with dynamic interface switching.
- **WireGuard**: Modern VPN tunnel with minimal overhead, crypto key routing. Good model for overlay addressing (public keys as addresses).
- **Tailscale/WireSock**: Userspace WireGuard implementations with NAT traversal, DERP relays. Key innovation: overlay addressing independent of physical network topology.
- **ZeroTier**: L2 Ethernet over L4 overlay with software-defined networking. Proprietary control plane.
- **Nebula (Slack)**: L3 overlay with certificate-based authentication, lighthouse nodes for discovery. Designed for loose mesh networks.

### Lesson for Fabric AHOE
Fabric should NOT reimplement VXLAN/GENEVE/WireGuard — those are L2/L3 overlays. AHOE is a *session continuity overlay* operating at the transport/tunnel layer (above tunnel.Session, below the application). The overlay wraps existing tunnel sessions with mobility, health scoring, and automatic failover.

---

## 2. Session Continuity

### Industry Approaches

- **MPTCP (Multipath TCP)**: Kernel-level multipath with subflows. Subflow migration, path management. Proven but requires kernel support — not available on all platforms.
- **SCTP**: Stream Control Transmission Protocol with multihoming. Built-in path failover. Not widely deployed on the internet (NAT/firewall traversal issues).
- **QUIC (RFC 9000)**: Connection migration built in — connection identified by Connection ID, not IP:port. After migration, the connection continues. Gold standard for modern session continuity.
- **Mobile IP / MIPv6**: Network-layer mobility with home agent. High latency, triangular routing.
- **Apple Multipath Connectivity**: Application-transparent multipath for iOS/macOS. Proprietary, uses Wi-Fi + cellular simultaneously.

### Lesson for Fabric AHOE
Fabric's session continuity should follow the QUIC model: session identified by an overlay session ID (independent of underlying transport address), session state migrates transparently. The existing tunnel.SessionMigrating state already supports this pattern.

---

## 3. Adaptive QoS

### Industry Approaches

- **DiffServ/IntServ**: Network-layer QoS — DSCP marking, RSVP reservations. Requires network infrastructure support.
- **FEC (Forward Error Correction)**: Redundant data to recover from packet loss without retransmission. Used in WebRTC, satellite links.
- **FEC with Stream Perceptual Encoding**: Adaptive codec selection based on available bandwidth (used in video streaming).
- **Network-aware Applications**: Applications adapt behavior based on network quality (e.g., YouTube adaptive bitrate, Zoom variable resolution).

### Lesson for Fabric AHOE
AHOE QoS operates at the transport selection level — choose the best underlying interface for each overlay session's QoS requirements. Not application-level codec adaptation. The QoS Manager scores links and the Route Selector picks the best match.

---

## 4. Disposable Email Mitigation

### Industry Approaches

- **Known disposable email blocklists**: Lists maintained by community/industry (disposable-email-domains, mailcheck, etc.)
- **SMTP-level verification**: Verify the mailbox exists before accepting (VRFY command, RCPT TO bounce detection).
- **Email verification flow**: Send verification link/code, require click within time window, one-time-use token.
- **Domain reputation scoring**: Age of domain, DNS records (MX/SPF/DKIM/DMARC presence), known good/bad patterns.
- **Gmail normalizations**:
  - Dot aliasing: `user.name@gmail.com` = `username@gmail.com`
  - Plus aliasing: `user+tag@gmail.com` = `user@gmail.com` (controversial — some systems reject plus addresses)
  - Googlemail.com = gmail.com

### Lesson for Fabric AHOE
Fabric's email verification policy should implement Gmail dot normalization, optional plus-address promotion to a tag field, an embedded disposable domain list with updatable interface, and standard email verification flow. Do NOT rely on email alone for identity — combine with identity engine.

---

## 5. State of the Art Comparison

| Dimension | Industry State | Fabric AHOE Status | Gap |
|-----------|---------------|-------------------|-----|
| Session Continuity | QUIC connection migration | Overlay session migration | Minor — QUIC is L4, Fabric is higher-level tunnel overlay |
| Adaptive QoS | DiffServ / FEC / adaptive codecs | Link scoring + route selection | Significant — no FEC, no codec adaptation |
| Overlay Networking | VXLAN/WireGuard/Nebula | Session continuity overlay | Different scope — not competing with L3 VPNs |
| Email Verification | SMTP checks + blocklists + verification flows | Normalization + detection + verification | Comparable — standard approach |
| Organic growth example | Tailscale started as userspace WireGuard wrapper, added DERP relays, ACLs, then SSH | AHOE wraps tunnel sessions with mobility | Similar layered approach |
| Example of overengineering | i3 window manager philosophy: avoid configuration DSLs, keep policy in external scripts | AHOE policy engine must not become a configuration language | Must enforce simple weight-based policy, not Turing-complete rules |

---

## 6. Key Takeaway

AHOE should be a **thin mobility layer** over the existing tunnel infrastructure — not a complete overlay networking stack. The core innovation is session continuity via health-scored link selection, not new tunneling protocols. Complexity should be in the scoring/selection logic, not in packet handling.
