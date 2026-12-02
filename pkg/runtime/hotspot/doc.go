// Package hotspot implements the Adaptive Hotspot Overlay Engine (AHOE).
//
// The AHOE provides a persistent virtual connectivity layer above physical
// network interfaces. Applications continue operating even when the underlying
// network changes. The overlay cooperates with the Cognitive Connectivity Fabric
// (CCF) through cognitive buses.
//
// Key components:
//   - HotspotManager — lifecycle and coordination
//   - OverlaySession — virtual session independent of physical interface
//   - InterfaceManager — registry of available physical interfaces
//   - SessionContinuity — interface switching, reconnection, migration
//   - QoSManager — connectivity quality scoring
//   - AdaptiveRouteSelector — best-interface selection
//   - BandwidthEstimator — throughput estimation
//   - ConnectivityPolicy — policy-driven interface decisions
//   - EmailVerificationPolicy — account verification with anti-abuse
package hotspot
