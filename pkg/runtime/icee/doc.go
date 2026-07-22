// Package icee implements the Intent, Context & Experience Engine (ICEE) for FCTR.
//
// The ICEE continuously understands the runtime context and estimates the most
// appropriate operating strategy. It is observe-only: the engine recommends but
// never directly executes actions. Every recommendation includes explainability
// metadata (why, observations, policies, evidence, assumptions).
//
// Architecture:
//   - IntentEngine   — classifies runtime intent from observable signals (12 types)
//   - ContextEngine  — continuously evaluates runtime context (14 dimensions)
//   - ExperienceEngine — maintains historical experience with trend analysis
//   - RecommendationEngine — generates typed recommendations with confidence
//
// Privacy: ICEE never inspects private user content, never relies on hidden
// surveillance, minimizes personal data collection, and prefers local processing.
// Intent estimation is based on observable runtime signals, user-defined policies
// and explainable evidence.
//
// Integration: ICEE integrates with the Cognitive Connectivity Fabric (CCF) via
// bus wiring (subscribes to event/telemetry/coordination/knowledge/intent/prediction,
// publishes to decision/intent/experience/knowledge/recommendation). It consumes
// data from the Network Digital Twin (NDT), observability platform, resilience
// engine, security engine, and deployment configuration.
package icee
