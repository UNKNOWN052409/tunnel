// Package genome implements the Flow Genome & Transport Genome Engine (FGTGE).
//
// A Genome is a versioned behavioral profile describing how networking decisions
// should be optimized under different runtime conditions. Genomes evolve
// using validated runtime observations — every update is explainable,
// auditable, and reversible.
//
// Architecture design principles:
//
//   - Evidence-driven: genomes evolve only after measurable evidence.
//   - Versioned: every change creates a new version with ancestry tracking.
//   - Reversible: all genomes support rollback to any previous version.
//   - Compatible: compatibility checks gate all activations.
//   - Private: no user content, personal data, or surveillance metrics.
//
// Sub-engines:
//
//   - EvolutionEngine: learns from observations, validates, versions, and promotes.
//   - SelectorEngine: picks the most appropriate genome using intent, context, and twin.
//   - ComparisonEngine: diffs genomes across performance/reliability dimensions.
//   - RollbackManager: safe rollback to previous versions.
//   - VersionManager: version numbering, ancestry, active pinning.
//   - CompatibilityEngine: checks genome x transport/runtime compatibility.
//
// Package location: pkg/runtime/genome/
package genome
