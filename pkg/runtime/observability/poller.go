package observability

import (
	"context"
	"sync"
	"time"
)

// PollerSource supplies actual scheduler observations. ShardStats includes the
// dedicated high-priority shard; its independently locked depths are approximate
// under concurrent queue activity. A nil slice means no queue observation.
type PollerSource interface {
	Metrics() map[string]int64
	ShardStats() []int
}

// Poller samples a scheduler and publishes its global queue depth. The callback
// retains ownership of cumulative-counter baselines and completion throughput.
// Worker occupancy and task latency cannot be inferred from these inputs.
type Poller struct {
	interval  time.Duration
	source    PollerSource
	collector *MetricsCollector
	publish   func(map[string]int64)

	lifecycleMu sync.Mutex
	started     bool
	stopped     bool
	stopCh      chan struct{}
	doneCh      chan struct{}
}

// NewPoller creates a single-generation poller. Stop must follow producer
// shutdown to observe its last counters, even if ctx has already ended polling.
func NewPoller(interval time.Duration, source PollerSource, collector *MetricsCollector, publish func(map[string]int64)) *Poller {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	return &Poller{
		interval: interval, source: source, collector: collector, publish: publish,
		stopCh: make(chan struct{}), doneCh: make(chan struct{}),
	}
}

// Start begins an immediate sample followed by periodic samples. Repeated starts
// and starts after Stop are no-ops. Cancellation ends the background loop only;
// Stop still collects a final sample after the producer has shut down.
func (p *Poller) Start(ctx context.Context) {
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()
	if p.started || p.stopped || ctx.Err() != nil {
		return
	}
	p.started = true
	go p.run(ctx)
}

// Done is closed when the background loop exits. Final publication is complete
// only after Stop returns.
func (p *Poller) Done() <-chan struct{} { return p.doneCh }

// Stop joins any in-flight collection before one final sample. Repeated or
// concurrent stops do not republish it. No callback runs after Stop returns.
func (p *Poller) Stop() {
	p.lifecycleMu.Lock()
	defer p.lifecycleMu.Unlock()
	if p.stopped {
		return
	}
	p.stopped = true
	if !p.started {
		close(p.doneCh)
		return
	}
	close(p.stopCh)
	<-p.doneCh
	p.collect()
}

func (p *Poller) run(ctx context.Context) {
	defer close(p.doneCh)
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	select {
	case <-ctx.Done():
		return
	case <-p.stopCh:
		return
	default:
	}
	p.collect()
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.stopCh:
			return
		case <-ticker.C:
			p.collect()
		}
	}
}

func (p *Poller) collect() {
	if p.source == nil || p.collector == nil {
		return
	}
	snapshot := p.source.Metrics()
	if depths := p.source.ShardStats(); depths != nil {
		depth, valid := 0, true
		for _, n := range depths {
			if n < 0 || n > int(^uint(0)>>1)-depth {
				valid = false
				break
			}
			depth += n
		}
		if valid {
			p.collector.SchedGlobalQDepth(depth)
		}
	}
	if snapshot != nil && p.publish != nil {
		p.publish(snapshot)
	}
}
