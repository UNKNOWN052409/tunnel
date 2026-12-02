// Package twin implements the Network Digital Twin (NDT) for the Fabric Runtime.
//
// The Network Digital Twin is a continuously updated, real-time internal
// representation of the runtime's network environment. It does NOT directly
// control networking — it continuously observes, models, predicts, and explains
// network behavior.
//
// Architecture:
//   - DigitalTwinEngine: lifecycle management, model registry, observation loop
//   - NetworkGraph: directed graph of network entities and relationships
//   - HistoricalModel: time-series storage with trend computation
//   - PredictionEngine: future state estimation with confidence scoring
//   - SimulationEngine: safe what-if analysis without affecting live traffic
//
// Every optimization performed by the runtime should use the Digital Twin as
// its primary knowledge source.
package twin
