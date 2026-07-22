package observability

import (
	"testing"
	"time"
)

func TestMetricsCollectorDCFE(t *testing.T) {
	r := NewMetricsRegistry()
	mc := NewMetricsCollector(r)

	mc.DCFENodeCount(5)
	mc.DCFEFederationCount(3)
	mc.DCFESyncInc()
	mc.DCFESyncErrorInc()
	mc.DCFEClusterHealth(1)
	mc.DCFELeaderChangeInc()
	mc.DCFEMembershipSize(10)
	mc.DCFESuspectedNodes(2)

	output := r.Collect()
	if !contains(output, "dcfe_node_count") {
		t.Error("expected dcfe_node_count in output")
	}
	if !contains(output, "dcfe_sync_total") {
		t.Error("expected dcfe_sync_total in output")
	}
	if !contains(output, "5") {
		t.Error("expected node count 5 in output")
	}
}

func TestMetricsCollectorResilience(t *testing.T) {
	r := NewMetricsRegistry()
	mc := NewMetricsCollector(r)

	mc.ResilienceFailureInc()
	mc.ResilienceRecoveryInc()
	mc.ResilienceRecoverySuccessInc()
	mc.ResilienceRecoveryFailedInc()
	mc.ResilienceHealthScore(0.95)
	mc.ResilienceSystemMode(1)
	mc.ResilienceCircuitsOpen(2)
	mc.ResilienceIsolationsActive(1)

	output := r.Collect()
	if !contains(output, "resilience_failures_total") {
		t.Error("expected resilience_failures_total")
	}
	if !contains(output, "resilience_health_score") {
		t.Error("expected resilience_health_score")
	}
	if !contains(output, "95") {
		t.Error("expected health score 95")
	}
}

func TestMetricsCollectorOrchestration(t *testing.T) {
	r := NewMetricsRegistry()
	mc := NewMetricsCollector(r)

	mc.OrchWorkflowStartedInc()
	mc.OrchWorkflowCompletedInc()
	mc.OrchWorkflowFailedInc()
	mc.OrchWorkflowCancelledInc()
	mc.OrchExecutionLatency(500 * time.Millisecond)
	mc.OrchActiveWorkflows(3)
	mc.OrchActiveNodes(12)

	output := r.Collect()
	if !contains(output, "orchestration_workflow_started_total") {
		t.Error("expected orchestration_workflow_started_total")
	}
}

func TestMetricsCollectorScheduler(t *testing.T) {
	r := NewMetricsRegistry()
	mc := NewMetricsCollector(r)

	mc.SchedTasksSubmittedInc()
	mc.SchedTasksCompletedInc()
	mc.SchedTasksFailedInc()
	mc.SchedTasksTimedOutInc()
	mc.SchedTasksCancelledInc()
	mc.SchedWorkersActive(4)
	mc.SchedWorkersParked(2)
	mc.SchedGlobalQDepth(10)
	mc.SchedTaskLatency(5 * time.Millisecond)
	mc.SchedInflight(3)

	output := r.Collect()
	if !contains(output, "fabric_tasks_submitted_total") {
		t.Error("expected fabric_tasks_submitted_total")
	}
}

func TestEventBusBasic(t *testing.T) {
	eb := NewEventBus()

	received := make(chan Event, 10)
	sub := eb.Subscribe(5, func(evt Event) {
		received <- evt
	}, EventNodeJoined)

	eb.Emit(Event{Type: EventNodeJoined, Source: "test", Timestamp: time.Now()})

	select {
	case evt := <-received:
		if evt.Type != EventNodeJoined {
			t.Errorf("expected EventNodeJoined, got %v", evt.Type)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for event")
	}

	eb.Unsubscribe(sub)
}

func TestEventBusMultiType(t *testing.T) {
	eb := NewEventBus()

	var received int
	sub := eb.Subscribe(0, func(evt Event) {
		received++
	}, EventNodeJoined, EventNodeLeft)

	eb.Emit(Event{Type: EventNodeJoined})
	eb.Emit(Event{Type: EventNodeLeft})
	eb.Emit(Event{Type: EventNodeFailed}) // not subscribed

	if received != 2 {
		t.Errorf("expected 2 events, got %d", received)
	}
	eb.Unsubscribe(sub)
}

func TestEventBusNonBlocking(t *testing.T) {
	eb := NewEventBus()

	// Subscribe with buffer size 1, emit 3 events
	sub := eb.Subscribe(1, func(evt Event) {}, EventNodeJoined)
	defer eb.Unsubscribe(sub)

	eb.Emit(Event{Type: EventNodeJoined})
	eb.Emit(Event{Type: EventNodeJoined})
	eb.Emit(Event{Type: EventNodeJoined})

	emitted, dropped := eb.Stats()
	if emitted != 3 {
		t.Errorf("expected 3 emitted, got %d", emitted)
	}
	if dropped <= 0 {
		t.Error("expected dropped > 0 (buffer was 1, 3 events)")
	}
	if sub.Dropped() <= 0 {
		t.Error("expected subscriber dropped > 0")
	}
}

func TestEventBusCatchAll(t *testing.T) {
	eb := NewEventBus()

	var count int
	sub := eb.Subscribe(0, func(evt Event) {
		count++
	}) // no types = catch-all

	eb.Emit(Event{Type: EventNodeJoined})
	eb.Emit(Event{Type: EventFailureDetected})
	eb.Emit(Event{Type: EventWorkflowStarted})

	if count != 3 {
		t.Errorf("expected 3 events for catch-all, got %d", count)
	}

	_ = sub
}

func TestEventBusStats(t *testing.T) {
	eb := NewEventBus()
	emitted, dropped := eb.Stats()
	if emitted != 0 || dropped != 0 {
		t.Errorf("expected 0,0 got %d,%d", emitted, dropped)
	}
	if eb.SubscriberCount() != 0 {
		t.Errorf("expected 0 subscribers, got %d", eb.SubscriberCount())
	}
}

func TestMetricsCollectorTransport(t *testing.T) {
	r := NewMetricsRegistry()
	mc := NewMetricsCollector(r)

	mc.TransportBytesSent(1024)
	mc.TransportBytesReceived(2048)
	mc.TransportConnsActive(5)
	mc.TransportConnsTotalInc()
	mc.TransportErrorInc()
	mc.TransportLatency(100 * time.Millisecond)

	output := r.Collect()
	if !contains(output, "transport_bytes_sent_total") {
		t.Error("expected transport_bytes_sent_total")
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && containsStr(s, substr)
}

func containsStr(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
