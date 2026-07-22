package resilience

import (
	"os"
	"sync"
	"testing"
	"time"
)

func TestHistoryStoreRecordFailure(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	id := s.RecordFailure(&FailureRecord{
		Component: "comp-a",
		Severity:  SeverityHigh,
		Category:  CategoryTransient,
		Symptoms:  []string{"timeout"},
	})
	if id == "" {
		t.Fatal("expected non-empty ID")
	}
}

func TestHistoryStoreRecordRecovery(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	failID := s.RecordFailure(&FailureRecord{Component: "comp-a"})
	id := s.RecordRecovery(&RecoveryRecord{
		FailureID: failID,
		Status:    RecoverySucceeded,
	})
	if id == "" {
		t.Fatal("expected non-empty ID")
	}
}

func TestHistoryStoreQueryFailuresByComponent(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	_ = s.RecordFailure(&FailureRecord{Component: "comp-a", Severity: SeverityLow})
	_ = s.RecordFailure(&FailureRecord{Component: "comp-b", Severity: SeverityLow})
	_ = s.RecordFailure(&FailureRecord{Component: "comp-a", Severity: SeverityHigh})

	results := s.QueryFailures(HistoryFilter{Component: "comp-a"})
	if len(results) != 2 {
		t.Errorf("expected 2 failures for comp-a, got %d", len(results))
	}
}

func TestHistoryStoreQueryFailuresBySeverity(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	_ = s.RecordFailure(&FailureRecord{Component: "a", Severity: SeverityLow})
	_ = s.RecordFailure(&FailureRecord{Component: "b", Severity: SeverityHigh})
	_ = s.RecordFailure(&FailureRecord{Component: "c", Severity: SeverityLow})

	results := s.QueryFailures(HistoryFilter{Severity: SeverityLow, HasSeverity: true})
	if len(results) != 2 {
		t.Errorf("expected 2 low-severity failures, got %d", len(results))
	}
}

func TestHistoryStoreQueryFailuresByTimeRange(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	now := time.Now()
	_ = s.RecordFailure(&FailureRecord{Component: "a", Timestamp: now.Add(-2 * time.Hour)})
	_ = s.RecordFailure(&FailureRecord{Component: "b", Timestamp: now.Add(-1 * time.Hour)})
	_ = s.RecordFailure(&FailureRecord{Component: "c", Timestamp: now})

	results := s.QueryFailures(HistoryFilter{
		TimeRangeFrom: now.Add(-90 * time.Minute),
		TimeRangeTo:   now.Add(10 * time.Minute),
	})
	if len(results) != 2 {
		t.Errorf("expected 2 failures in time range, got %d", len(results))
	}
}

func TestHistoryStoreQueryFailuresLimit(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	for i := 0; i < 10; i++ {
		_ = s.RecordFailure(&FailureRecord{Component: "comp"})
	}

	results := s.QueryFailures(HistoryFilter{Limit: 3})
	if len(results) != 3 {
		t.Errorf("expected 3 results with limit=3, got %d", len(results))
	}
}

func TestHistoryStoreStats(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	_ = s.RecordFailure(&FailureRecord{Component: "a", Severity: SeverityHigh, Category: CategoryTransient})
	_ = s.RecordFailure(&FailureRecord{Component: "a", Severity: SeverityHigh, Category: CategoryTransient})
	_ = s.RecordFailure(&FailureRecord{Component: "b", Severity: SeverityLow, Category: CategoryBug})

	stats := s.GetFailureStats()
	if stats.TotalFailures != 3 {
		t.Errorf("expected 3 total, got %d", stats.TotalFailures)
	}
	if stats.BySeverity[SeverityHigh] != 2 {
		t.Errorf("expected 2 high severity, got %d", stats.BySeverity[SeverityHigh])
	}
	if stats.ByComponent["a"] != 2 {
		t.Errorf("expected 2 for comp a, got %d", stats.ByComponent["a"])
	}
}

func TestHistoryStoreRecoveryStats(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	_ = s.RecordRecovery(&RecoveryRecord{Status: RecoverySucceeded, Duration: 1 * time.Second, Actions: []string{"RETRY"}})
	_ = s.RecordRecovery(&RecoveryRecord{Status: RecoverySucceeded, Duration: 2 * time.Second, Actions: []string{"RETRY"}})
	_ = s.RecordRecovery(&RecoveryRecord{Status: RecoveryFailed, Duration: 3 * time.Second, Actions: []string{"RESTART"}})

	stats := s.GetRecoveryStats()
	if stats.TotalRecoveries != 3 {
		t.Errorf("expected 3 total, got %d", stats.TotalRecoveries)
	}
	if stats.SuccessCount != 2 {
		t.Errorf("expected 2 successes, got %d", stats.SuccessCount)
	}
	if stats.FailedCount != 1 {
		t.Errorf("expected 1 failure, got %d", stats.FailedCount)
	}
	if stats.SuccessRate != 2.0/3.0 {
		t.Errorf("expected success rate 0.666..., got %f", stats.SuccessRate)
	}
	if stats.AvgDuration == 0 {
		t.Error("expected non-zero average duration")
	}
}

func TestHistoryStoreGC(t *testing.T) {
	s := NewHistoryStore(100, 1*time.Hour) // 1 hour retention
	now := time.Now()

	// Add a record from 2 hours ago (should be GC'd)
	_ = s.RecordFailure(&FailureRecord{
		Component: "old",
		Timestamp: now.Add(-2 * time.Hour),
	})
	// Add a recent record (should survive)
	_ = s.RecordFailure(&FailureRecord{
		Component: "new",
		Timestamp: now,
	})

	s.gc()

	results := s.QueryFailures(HistoryFilter{})
	if len(results) != 1 {
		t.Errorf("expected 1 record after GC, got %d", len(results))
	}
	if len(results) > 0 && results[0].Component != "new" {
		t.Errorf("expected surviving record to be 'new', got %s", results[0].Component)
	}
}

func TestHistoryStoreRingBufferOverflow(t *testing.T) {
	s := NewHistoryStore(5, 24*time.Hour) // max 5 records
	for i := 0; i < 10; i++ {
		_ = s.RecordFailure(&FailureRecord{Component: "comp"})
	}

	results := s.QueryFailures(HistoryFilter{})
	if len(results) > 5 {
		t.Errorf("expected at most 5 records after overflow, got %d", len(results))
	}
}

func TestHistoryStoreConcurrent(t *testing.T) {
	s := NewHistoryStore(1000, 24*time.Hour)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.RecordFailure(&FailureRecord{Component: "comp-a"})
			_ = s.RecordRecovery(&RecoveryRecord{Status: RecoverySucceeded})
			_ = s.QueryFailures(HistoryFilter{Component: "comp-a"})
			_ = s.GetFailureStats()
		}()
	}
	wg.Wait()
}

func TestHistoryStorePersistence(t *testing.T) {
	path := t.TempDir() + "/history.json"
	s := NewHistoryStore(100, 24*time.Hour)
	s.SetPersistencePath(path)

	_ = s.RecordFailure(&FailureRecord{Component: "persisted-comp", Severity: SeverityHigh})
	_ = s.RecordRecovery(&RecoveryRecord{Status: RecoverySucceeded, Actions: []string{"RETRY"}})

	if err := s.SaveSnapshot(); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}

	// Load into a new store
	s2 := NewHistoryStore(100, 24*time.Hour)
	if err := s2.LoadSnapshot(path); err != nil {
		t.Fatalf("LoadSnapshot failed: %v", err)
	}

	results := s2.QueryFailures(HistoryFilter{Component: "persisted-comp"})
	if len(results) != 1 {
		t.Errorf("expected 1 persisted failure, got %d", len(results))
	}

	recoveries := s2.QueryRecoveries(HistoryFilter{})
	if len(recoveries) != 1 {
		t.Errorf("expected 1 persisted recovery, got %d", len(recoveries))
	}

	_ = os.Remove(path)
}

func TestHistoryStorePersistenceNoPath(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	err := s.SaveSnapshot()
	if err != nil {
		t.Errorf("expected no error when persistence path is empty, got %v", err)
	}
}

func TestHistoryStorePersistenceMissingFile(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	err := s.LoadSnapshot("/nonexistent/path.json")
	if err != nil {
		t.Errorf("expected no error for missing file, got %v", err)
	}
}

func TestHistoryStoreStartStop(t *testing.T) {
	s := NewHistoryStore(100, 24*time.Hour)
	ctx := t.Context()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if err := s.Stop(); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
}
