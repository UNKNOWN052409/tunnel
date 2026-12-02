# Phase 18.3 — Network Digital Twin: State of the Art Research

## Status: NOT VERIFIED (web access unavailable)
*All research is based on offline knowledge. No URLs were visited.*

## Digital Twins — General

**Definition**: A digital twin is a virtual representation that mirrors a physical entity throughout its lifecycle, using real-time data to enable understanding, learning, and reasoning.

**Key attributes**:
- **Connected** — continuously synchronized with the physical counterpart
- **Historical** — retains state history for trend analysis
- **Predictive** — forecasts future states
- **Simulative** — supports what-if analysis without affecting the real system

## Network Digital Twins

Network digital twins extend the concept to communications networks. Known approaches:

| Approach | Description | Example |
|----------|-------------|---------|
| **Configuration Twins** | Model network topology and device config for planning | Nokia NSP, Juniper Paragon |
| **Traffic Twins** | Model traffic flows and congestion for optimization | Cisco WAE, Huawei iMaster NCE |
| **Performance Twins** | Model QoS, latency, jitter for SLA verification | VMware NSX, Ciena Blue Planet |
| **Security Twins** | Model trust boundaries and threat surfaces | Darktrace Cyber AI |

**Key observation**: Most commercial NDTs focus on *planning and what-if analysis* rather than *online runtime prediction*. The Fabric NDT is closer to an *online adaptive network model* than a traditional planning twin.

## Self-Managing Networks / MAPE-K

MAPE-K (Monitor-Analyze-Plan-Execute over a Knowledge base) is the dominant autonomic computing reference architecture:

1. **Monitor** — collect data from managed resources
2. **Analyze** — correlate, detect anomalies, predict trends
3. **Plan** — select actions to achieve goals
4. **Execute** — apply selected actions
5. **Knowledge** — shared data store across all phases

Fabric's CCF is explicitly MAPE-K-based. The NDT lives in the **Monitor** and **Analyze** phases — it observes and models but does not execute.

## Knowledge Graphs for Network Operations

Academic research (Clark et al., Combes et al.) proposes knowledge graphs for network management:

- **Entities**: interfaces, links, routes, flows, policies, SLAs, failures
- **Relations**: depends-on, carries, protects, violates, meets
- **Properties**: state, capacity, utilization, latency, cost

The NDT Network Graph is a lightweight application of this — a runtime knowledge graph without a graph database.

## Network State Estimation & Adaptive Models

Key techniques from literature:

| Technique | Use Case | Limitation |
|-----------|----------|------------|
| **Moving Average** | Bandwidth estimation | Lags during rapid changes |
| **Exponential Smoothing** | Latency trend prediction | Sensitive to spikes |
| **Linear Regression (online)** | Throughput prediction | Assumes linearity |
| **Change Point Detection** | Failure/event identification | Requires tuning |
| **Kalman Filters** | State estimation, jitter filtering | Computational cost (n³ covariance) |

Fabric NDT uses **moving average and exponential smoothing** for trend computation (low overhead, no deps). Kalman filters are noted as a future improvement path.

## Comparison: Fabric NDT vs. Commercial/Academic

| Dimension | Commercial NDT (Nokia, Cisco) | Academic NDT | Fabric NDT (this phase) |
|-----------|-------------------------------|--------------|-------------------------|
| **Scope** | Network planning, capacity mgmt | Specialized algorithms | Runtime state modeling |
| **Data Sources** | SNMP, NetFlow, BGP | Simulation traces | Internal runtime state |
| **Update Rate** | Minutes to hours | N/A (offline) | Milliseconds to seconds |
| **Prediction** | Traffic forecasting | Algorithm-specific | Trend extrapolation |
| **Simulation** | Full network simulation | Domain-specific | State snapshot what-if |
| **Dependencies** | Proprietary databases | MATLAB, Python, NS-3 | Go stdlib only |
| **Integration** | Management plane | Research tooling | CCF buses, runtime API |

## Implications for Fabric NDT

1. **No comparable open-source runtime NDT exists** in Go stdlib-only scope — this is novel
2. **Prediction accuracy is limited** without real network probes (same limitation as AHOE)
3. **The NDT adds value as a centralized model** — without it, every downstream consumer (healing engine, optimizer, router) must independently track raw state
4. **Simulation fidelity depends on model granularity** — coarse models produce coarse predictions
5. **Historical trend data is the primary value** — even simple trends enable better decisions than raw state alone

## Summary

The Fabric NDT is a pragmatic, stdlib-only implementation of a runtime network digital twin. It doesn't compete with commercial planning twins but fills a gap: *online, real-time network state modeling for autonomic runtime decisions*. The primary risks are:
- Prediction quality without real network probes
- Synchronization overhead for the observation pipeline
- Maintenance cost vs. direct observation by consumers

These are honestly documented in the BHE and architecture review.

---

*Research conducted: offline (NOT VERIFIED for web sources)*
