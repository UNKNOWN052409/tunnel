package hotspot

import (
	"math"
	"sort"
	"sync"
	"time"
)

// ──────────────────────────────────────────────
// QoSManager — connectivity quality scoring
// ──────────────────────────────────────────────

// QoSWeights configures how QoS dimensions are weighted.
type QoSWeights struct {
	Latency    float64 `json:"latency"`
	PacketLoss float64 `json:"packet_loss"`
	Jitter     float64 `json:"jitter"`
	Bandwidth  float64 `json:"bandwidth"`
	Stability  float64 `json:"stability"`
	LinkHealth float64 `json:"link_health"`
	Cost       float64 `json:"cost"`
	Power      float64 `json:"power"`
}

// DefaultQoSWeights returns default QoS scoring weights.
func DefaultQoSWeights() QoSWeights {
	return QoSWeights{
		Latency:    0.25,
		PacketLoss: 0.20,
		Jitter:     0.10,
		Bandwidth:  0.15,
		Stability:  0.15,
		LinkHealth: 0.15,
		Cost:       0.0,
		Power:      0.0,
	}
}

// QoSManager scores interface health against QoS requirements.
type QoSManager struct {
	mu sync.RWMutex

	weights QoSWeights

	// Configurable thresholds
	latencyIdeal   time.Duration
	latencyMax     time.Duration
	lossIdeal      float64
	lossMax        float64
	jitterIdeal    time.Duration
	jitterMax      time.Duration
	bandwidthMin   float64
	bandwidthIdeal float64
}

// NewQoSManager creates a QoS manager with default thresholds.
func NewQoSManager() *QoSManager {
	return &QoSManager{
		weights:        DefaultQoSWeights(),
		latencyIdeal:   5 * time.Millisecond,
		latencyMax:     500 * time.Millisecond,
		lossIdeal:      0.0,
		lossMax:        0.2,
		jitterIdeal:    1 * time.Millisecond,
		jitterMax:      100 * time.Millisecond,
		bandwidthMin:   0.1,
		bandwidthIdeal: 100.0,
	}
}

// SetWeights updates the QoS scoring weights. Negative or nonfinite weights,
// and weights whose sum overflows, are ignored without replacing prior weights.
// All-zero weights remain valid: the existing policy bonus still applies.
func (qm *QoSManager) SetWeights(w QoSWeights) {
	if !validQoSWeights(w) {
		return
	}
	qm.mu.Lock()
	defer qm.mu.Unlock()
	qm.weights = w
}

func validQoSWeights(w QoSWeights) bool {
	sum := 0.0
	for _, weight := range [...]float64{w.Latency, w.PacketLoss, w.Jitter, w.Bandwidth, w.Stability, w.LinkHealth, w.Cost, w.Power} {
		if math.IsNaN(weight) || math.IsInf(weight, 0) || weight < 0 {
			return false
		}
		sum += weight
	}
	return !math.IsInf(sum+0.2, 0) // Include the unchanged policy bonus.
}

// Weights returns current QoS weights.
func (qm *QoSManager) Weights() QoSWeights {
	qm.mu.RLock()
	defer qm.mu.RUnlock()
	return qm.weights
}

// ScoreInterface computes a composite score for an interface against a QoS class.
// Returns 0.0 (worst) to 1.0 (best). Invalid raw health returns an error-status
// score with no measured components; it cannot publish nonfinite score data.
func (qm *QoSManager) ScoreInterface(qos QoSClass, health *InterfaceHealth, policy ConnectivityPolicy) *InterfaceScore {
	qm.mu.RLock()
	defer qm.mu.RUnlock()

	score := &InterfaceScore{Status: interfaceSensorStatus(health)}
	if health != nil {
		score.InterfaceID = health.InterfaceID
		if invalid := interfaceHealthValidationError(health); invalid != "" {
			score.Status = SensorError
			score.Reasons = []string{"invalid_health", invalid}
			return score
		}
	}
	if score.Status != SensorObserved {
		score.Reasons = []string{"health_unobserved"}
		return score
	}
	if !health.Alive {
		score.Reasons = []string{"interface_down"}
		return score
	}

	// Score each dimension (0.0 = bad, 1.0 = good)
	score.Latency = qm.scoreLatency(health.Latency, qos)
	score.PacketLoss = qm.scorePacketLoss(health.PacketLoss, qos)
	score.Jitter = qm.scoreJitter(health.Jitter, qos)
	score.Bandwidth = qm.scoreBandwidth(health.Bandwidth, qos)
	score.Stability = health.Stability
	score.LinkHealth = health.LinkHealth

	// Cost is inverted: lower cost = higher score
	if health.Congestion > 0 {
		score.Cost = 1.0 - math.Min(health.Congestion, 1.0)
	} else {
		score.Cost = 1.0
	}

	// Interface health carries no power measurement; do not award a default bonus.

	// Apply policy fit
	score.PolicyFit = qm.scorePolicyFit(health, policy)
	reasons := make([]string, 0)

	// Composite score with weights
	total := 0.0
	total += score.Latency * qm.weights.Latency
	total += score.PacketLoss * qm.weights.PacketLoss
	total += score.Jitter * qm.weights.Jitter
	total += score.Bandwidth * qm.weights.Bandwidth
	total += score.Stability * qm.weights.Stability
	total += score.LinkHealth * qm.weights.LinkHealth
	total += score.Cost * qm.weights.Cost
	total += score.Power * qm.weights.Power
	total += score.PolicyFit * 0.2 // policy is bonus

	// Normalize by active weight sum
	weightSum := qm.weights.Latency + qm.weights.PacketLoss + qm.weights.Jitter +
		qm.weights.Bandwidth + qm.weights.Stability + qm.weights.LinkHealth +
		qm.weights.Cost + qm.weights.Power + 0.2 // policy
	if weightSum > 0 {
		total /= weightSum
	}

	score.Total = math.Max(0, math.Min(1, total))

	// Build reasons for scoring
	if score.Latency < 0.5 {
		reasons = append(reasons, "high_latency")
	}
	if score.PacketLoss < 0.5 {
		reasons = append(reasons, "packet_loss")
	}
	if score.Bandwidth < 0.3 {
		reasons = append(reasons, "low_bandwidth")
	}
	if score.Stability < 0.5 {
		reasons = append(reasons, "unstable")
	}
	if score.PolicyFit < 0.5 {
		reasons = append(reasons, "policy_mismatch")
	}
	score.Reasons = reasons

	return score
}

func (qm *QoSManager) scoreLatency(latency time.Duration, qos QoSClass) float64 {
	// Different QoS classes have different expectations
	var ideal, max time.Duration
	switch qos {
	case QoSRealTime:
		ideal, max = 5*time.Millisecond, 100*time.Millisecond
	case QoSInteractive:
		ideal, max = 10*time.Millisecond, 300*time.Millisecond
	case QoSStreaming:
		ideal, max = 20*time.Millisecond, 500*time.Millisecond
	case QSGBulk:
		ideal, max = 50*time.Millisecond, 1*time.Second
	default:
		ideal, max = qm.latencyIdeal, qm.latencyMax
	}

	return qm.scoreLinear(ideal, max, latency)
}

func (qm *QoSManager) scorePacketLoss(loss float64, qos QoSClass) float64 {
	var ideal, max float64
	switch qos {
	case QoSRealTime:
		ideal, max = 0.0, 0.02
	case QoSInteractive:
		ideal, max = 0.0, 0.05
	case QoSStreaming:
		ideal, max = 0.0, 0.05
	case QSGBulk:
		ideal, max = 0.0, 0.15
	default:
		ideal, max = qm.lossIdeal, qm.lossMax
	}
	return qm.scoreLinearF(ideal, max, loss)
}

func (qm *QoSManager) scoreJitter(jitter time.Duration, qos QoSClass) float64 {
	var ideal, max time.Duration
	switch qos {
	case QoSRealTime:
		ideal, max = 1*time.Millisecond, 20*time.Millisecond
	case QoSInteractive:
		ideal, max = 2*time.Millisecond, 50*time.Millisecond
	case QoSStreaming:
		ideal, max = 5*time.Millisecond, 100*time.Millisecond
	default:
		ideal, max = qm.jitterIdeal, qm.jitterMax
	}
	return qm.scoreLinear(ideal, max, jitter)
}

func (qm *QoSManager) scoreBandwidth(bw float64, qos QoSClass) float64 {
	var min, ideal float64
	switch qos {
	case QoSRealTime:
		min, ideal = 1.0, 50.0
	case QoSInteractive:
		min, ideal = 0.5, 20.0
	case QoSStreaming:
		min, ideal = 5.0, 100.0
	case QSGBulk:
		min, ideal = 0.1, 10.0
	default:
		min, ideal = qm.bandwidthMin, qm.bandwidthIdeal
	}

	if bw <= 0 {
		return 0
	}
	if bw >= ideal {
		return 1.0
	}
	if bw <= min {
		return 0
	}
	return (bw - min) / (ideal - min)
}

func (qm *QoSManager) scorePolicyFit(health *InterfaceHealth, policy ConnectivityPolicy) float64 {
	score := 1.0

	if policy.MaxLatency > 0 && health.Latency > policy.MaxLatency {
		score -= 0.5
	}
	if policy.MaxPacketLoss > 0 && health.PacketLoss > policy.MaxPacketLoss {
		score -= 0.5
	}
	if policy.MinBandwidth > 0 && health.Bandwidth < policy.MinBandwidth {
		score -= 0.5
	}

	return math.Max(0, score)
}

// scoreLinear maps a value between ideal and max to 1.0→0.0.
func (qm *QoSManager) scoreLinear(ideal, max, val time.Duration) float64 {
	if val <= ideal {
		return 1.0
	}
	if val >= max {
		return 0.0
	}
	return 1.0 - float64(val-ideal)/float64(max-ideal)
}

func (qm *QoSManager) scoreLinearF(ideal, max, val float64) float64 {
	if val <= ideal {
		return 1.0
	}
	if val >= max {
		return 0.0
	}
	return 1.0 - (val-ideal)/(max-ideal)
}

// ScoreOverlay generates interface scores for an overlay session.
func (qm *QoSManager) ScoreOverlay(os *OverlaySession, ifaceHealth map[InterfaceID]*InterfaceHealth, policy ConnectivityPolicy) []*InterfaceScore {
	scores := make([]*InterfaceScore, 0, len(ifaceHealth))

	os.mu.RLock()
	qos := os.QoSClass
	os.mu.RUnlock()

	for _, health := range ifaceHealth {
		if interfaceSensorStatus(health) != SensorObserved || !health.Alive {
			continue
		}
		score := qm.ScoreInterface(qos, health, policy)
		scores = append(scores, score)
	}

	// Sort descending by total score
	sort.Slice(scores, func(i, j int) bool {
		return scores[i].Total > scores[j].Total
	})

	return scores
}

// ──────────────────────────────────────────────
// AdaptiveRouteSelector — best-interface selection
// ──────────────────────────────────────────────

// AdaptiveRouteSelector selects the best interface for an overlay session.
type AdaptiveRouteSelector struct {
	mu  sync.RWMutex
	qos *QoSManager
	hm  *HotspotManager
}

// NewAdaptiveRouteSelector creates a new route selector.
func NewAdaptiveRouteSelector(hm *HotspotManager) *AdaptiveRouteSelector {
	return &AdaptiveRouteSelector{
		qos: NewQoSManager(),
		hm:  hm,
	}
}

// SelectBestInterface finds the best interface for an overlay session.
func (ars *AdaptiveRouteSelector) SelectBestInterface(os *OverlaySession, policy ConnectivityPolicy) (*InterfaceScore, error) {
	hm := ars.hm

	// Get current interface health
	hm.mu.RLock()
	ifaceHealth := make(map[InterfaceID]*InterfaceHealth, len(hm.ifaceHealth))
	now := time.Now()
	for ifID, h := range hm.ifaceHealth {
		if hm.hasCurrentInterfaceHealth(h, now) && h.Alive {
			ifaceHealth[ifID] = h
		}
	}
	policyCopy := hm.policy
	// Use the passed policy if it differs from zero value
	if hasPolicy(policy) {
		policyCopy = policy
	}
	// Check thermal/power state
	thermal := hm.thermalState
	power := hm.powerState

	// Check preferred/blocked interfaces
	preferred := make(map[InterfaceType]bool)
	blocked := make(map[InterfaceType]bool)
	for _, t := range policyCopy.PreferredInterfaces {
		preferred[t] = true
	}
	for _, t := range policyCopy.BlockedInterfaces {
		blocked[t] = true
	}
	hm.mu.RUnlock()

	// Get interface info for type filtering
	interfaceTypes := make(map[InterfaceID]InterfaceType)
	for _, info := range hm.ListInterfaces() {
		interfaceTypes[info.ID] = info.Type
	}

	// Score all alive interfaces
	scores := ars.qos.ScoreOverlay(os, ifaceHealth, policyCopy)

	// Filter and adjust scores
	filtered := make([]*InterfaceScore, 0, len(scores))
	for _, s := range scores {
		ifaceType, hasType := interfaceTypes[s.InterfaceID]
		if !hasType {
			continue
		}

		// Apply blocked interfaces
		if blocked[ifaceType] {
			continue
		}

		// Apply thermal throttling — if thermal is critical, deprioritize high-power interfaces
		if thermal.Status == SensorObserved && thermal.Error == "" && thermal.Level >= ThermalWarning {
			if ifaceType == InterfaceMobileHotspot || ifaceType == InterfaceUSBTethering {
				s.Total *= 0.5 // significantly deprioritize on thermal warning
			}
		}

		// Apply power awareness — on battery, prefer low-power interfaces
		if power.Status == SensorObserved && power.Error == "" && power.Source == PowerBattery && power.BatteryLevel < 30 {
			if ifaceType == InterfaceWiFi || ifaceType == InterfaceEthernet {
				s.Total *= 1.2 // boost wired/wifi on low battery
			}
			if ifaceType == InterfaceMobileHotspot {
				s.Total *= 0.3 // strongly deprioritize hotspot on low battery
			}
		}

		// Apply preferred interface boost
		if preferred[ifaceType] {
			s.Total = math.Min(1.0, s.Total*1.1) // 10% boost
		}

		filtered = append(filtered, s)
	}

	// Re-sort after adjustments
	sort.Slice(filtered, func(i, j int) bool {
		return filtered[i].Total > filtered[j].Total
	})

	if len(filtered) == 0 {
		return nil, ErrNoSuitableInterface
	}

	// Return best score
	return filtered[0], nil
}

// QoSManager returns the underlying QoS manager.
func (ars *AdaptiveRouteSelector) QoSManager() *QoSManager {
	return ars.qos
}

// hasPolicy checks whether a ConnectivityPolicy contains meaningful configuration.
func hasPolicy(p ConnectivityPolicy) bool {
	return p.PreferPerformance || p.PreferReliability || p.PreferLowPower || p.PreferLowCost ||
		p.MinBandwidth > 0 || p.MaxLatency > 0 || p.MaxPacketLoss > 0 ||
		len(p.PreferredInterfaces) > 0 || len(p.BlockedInterfaces) > 0
}
