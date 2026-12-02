// Package distributed implements the Distributed Coordination & Federation Engine (DCFE).
// Architecture overview:
//
//	┌──────────────────────────────────────────────────────────┐
//	│                    DCFE (distributed)                     │
//	│  ┌──────────┐ ┌──────────┐ ┌────────────┐ ┌──────────┐ │
//	│  │   Node   │ │Membership│ │ Capability │ │Metadata  │ │
//	│  │ Registry │ │   Mgr    │ │ Discovery  │ │  Store   │ │
//	│  └────┬─────┘ └────┬─────┘ └──────┬─────┘ └────┬─────┘ │
//	│       │             │              │             │        │
//	│  ┌────▼─────────────▼──────────────▼─────────────▼────┐  │
//	│  │                 Federation Manager                  │  │
//	│  │    ┌────────────┐  ┌────────────┐  ┌────────────┐  │  │
//	│  │    │ Federation │  │   Trust    │  │ Federation │  │  │
//	│  │    │  State     │  │   Store    │  │   Sync     │  │  │
//	│  │    └────────────┘  └────────────┘  └────────────┘  │  │
//	│  └──────────────────────┬──────────────────────────────┘  │
//	│                         │                                 │
//	│  ┌──────────────────────▼──────────────────────────────┐  │
//	│  │              Synchronization Engine                  │  │
//	│  │  ┌──────────┐ ┌──────────┐ ┌────────────────────┐  │  │
//	│  │  │Full Sync │ │ Delta    │ │Conflict Resolution │  │  │
//	│  │  │ Engine   │ │ Sync     │ │  Strategies         │  │  │
//	│  │  └──────────┘ └──────────┘ └────────────────────┘  │  │
//	│  └──────────────────────┬──────────────────────────────┘  │
//	│                         │                                 │
//	│  ┌──────────────────────▼──────────────────────────────┐  │
//	│  │  Security / Health / Observability                   │  │
//	│  └─────────────────────────────────────────────────────┘  │
//	└──────────────────────────────────────────────────────────┘
//
// Integration with FabricRuntime:
//   - Created via WithFederation/WithFederationConfig builder
//   - Started after resilience, before orchestration
//   - Stopped before runtime phase change (graceful leave)
package distributed
