package store

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/knowledge"
)

func makeEntry(id string, cat knowledge.KnowledgeCategory, conf float64) *knowledge.KnowledgeEntry {
	return &knowledge.KnowledgeEntry{
		ID:         knowledge.KnowledgeID(id),
		Category:   cat,
		Confidence: conf,
		Timestamp:  time.Now(),
		Version:    1,
		Source:     "test",
		Expiration: time.Now().Add(24 * time.Hour),
	}
}

func TestStoreSetGet(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	entry := makeEntry("test1", knowledge.CategoryPerformance, 0.8)
	if err := s.Set(entry); err != nil {
		t.Fatalf("Set failed: %v", err)
	}
	got, err := s.Get("test1")
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.ID != "test1" {
		t.Errorf("expected 'test1', got '%s'", got.ID)
	}
}

func TestStoreGetNotFound(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	_, err := s.Get("nonexistent")
	if err != knowledge.ErrEntryNotFound {
		t.Errorf("expected ErrEntryNotFound, got %v", err)
	}
}

func TestStoreSetInvalidConfidence(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	entry := makeEntry("bad", knowledge.CategoryPerformance, 1.5)
	err := s.Set(entry)
	if err != knowledge.ErrInvalidConfidence {
		t.Errorf("expected ErrInvalidConfidence, got %v", err)
	}
}

func TestStoreSetEmptyID(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	entry := makeEntry("", knowledge.CategoryPerformance, 0.5)
	err := s.Set(entry)
	if err == nil {
		t.Error("expected error for empty ID")
	}
}

func TestStoreDelete(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	_ = s.Set(makeEntry("del", knowledge.CategoryPerformance, 0.5))
	if err := s.Delete("del"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	_, err := s.Get("del")
	if err != knowledge.ErrEntryNotFound {
		t.Errorf("expected ErrEntryNotFound after delete, got %v", err)
	}
}

func TestStoreDeleteNotFound(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	err := s.Delete("nonexistent")
	if err != knowledge.ErrEntryNotFound {
		t.Errorf("expected ErrEntryNotFound, got %v", err)
	}
}

func TestStoreList(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	_ = s.Set(makeEntry("a", knowledge.CategoryPerformance, 0.5))
	_ = s.Set(makeEntry("b", knowledge.CategorySecurity, 0.8))
	_ = s.Set(makeEntry("c", knowledge.CategoryRouting, 0.3))

	ids, err := s.List()
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(ids) != 3 {
		t.Fatalf("expected 3 IDs, got %d: %v", len(ids), ids)
	}
}

func TestStoreListEmpty(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	ids, err := s.List()
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("expected empty list, got %v", ids)
	}
}

func TestStoreQueryByCategory(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	_ = s.Set(makeEntry("p", knowledge.CategoryPerformance, 0.5))
	_ = s.Set(makeEntry("s", knowledge.CategorySecurity, 0.8))
	_ = s.Set(makeEntry("r", knowledge.CategoryRouting, 0.3))

	results, err := s.Query(knowledge.KnowledgeFilter{
		Categories: []knowledge.KnowledgeCategory{knowledge.CategoryPerformance},
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	if results[0].ID != "p" {
		t.Errorf("expected ID 'p', got '%s'", results[0].ID)
	}
}

func TestStoreQueryByMinConfidence(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	_ = s.Set(makeEntry("low", knowledge.CategoryPerformance, 0.3))
	_ = s.Set(makeEntry("high", knowledge.CategoryPerformance, 0.9))

	results, err := s.Query(knowledge.KnowledgeFilter{
		MinConfidence: 0.5,
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	if results[0].ID != "high" {
		t.Errorf("expected ID 'high', got '%s'", results[0].ID)
	}
}

func TestStoreQueryBySource(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	a := makeEntry("a", knowledge.CategoryPerformance, 0.5)
	a.Source = "src1"
	b := makeEntry("b", knowledge.CategoryPerformance, 0.5)
	b.Source = "src2"
	_ = s.Set(a)
	_ = s.Set(b)

	results, err := s.Query(knowledge.KnowledgeFilter{
		Sources: []string{"src1"},
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 result, got %d", len(results))
	}
	if results[0].ID != "a" {
		t.Errorf("expected ID 'a', got '%s'", results[0].ID)
	}
}

func TestStoreSize(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	if s.Size() != 0 {
		t.Errorf("expected size 0, got %d", s.Size())
	}
	_ = s.Set(makeEntry("a", knowledge.CategoryPerformance, 0.5))
	if s.Size() != 1 {
		t.Errorf("expected size 1, got %d", s.Size())
	}
	_ = s.Set(makeEntry("b", knowledge.CategoryPerformance, 0.5))
	if s.Size() != 2 {
		t.Errorf("expected size 2, got %d", s.Size())
	}
}

func TestStoreGC(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	live := makeEntry("live", knowledge.CategoryPerformance, 0.5)
	_ = s.Set(live)

	dead := makeEntry("dead", knowledge.CategoryPerformance, 0.5)
	dead.Expiration = time.Now().Add(-1 * time.Hour)
	_ = s.Set(dead)

	removed := s.GC()
	if removed != 1 {
		t.Errorf("expected 1 removed, got %d", removed)
	}
	if s.Size() != 1 {
		t.Errorf("expected size 1 after GC, got %d", s.Size())
	}
}

func TestStorePersistence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.json")

	s := NewInMemoryKnowledgeStore()
	_ = s.Set(makeEntry("a", knowledge.CategoryPerformance, 0.5))
	_ = s.Set(makeEntry("b", knowledge.CategorySecurity, 0.8))

	if err := s.SaveSnapshot(path); err != nil {
		t.Fatalf("SaveSnapshot failed: %v", err)
	}

	s2 := NewInMemoryKnowledgeStore()
	if err := s2.LoadSnapshot(path); err != nil {
		t.Fatalf("LoadSnapshot failed: %v", err)
	}

	if s2.Size() != 2 {
		t.Errorf("expected size 2 after load, got %d", s2.Size())
	}

	entry, err := s2.Get("a")
	if err != nil {
		t.Fatalf("Get after load failed: %v", err)
	}
	if entry.Category != knowledge.CategoryPerformance {
		t.Errorf("expected CategoryPerformance, got %v", entry.Category)
	}
}

func TestStorePersistenceInvalidFile(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	err := s.LoadSnapshot("/nonexistent/path/snapshot.json")
	if err == nil {
		t.Error("expected error for nonexistent file")
	}
}

func TestStoreGetRelated(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	a := makeEntry("a", knowledge.CategoryRouting, 0.5)
	a.Relationships = []knowledge.KnowledgeID{"b"}
	_ = s.Set(a)

	b := makeEntry("b", knowledge.CategoryRouting, 0.5)
	b.Relationships = []knowledge.KnowledgeID{"c"}
	_ = s.Set(b)

	c := makeEntry("c", knowledge.CategoryRouting, 0.5)
	_ = s.Set(c)

	related, err := s.GetRelated("a", 5)
	if err != nil {
		t.Fatalf("GetRelated failed: %v", err)
	}
	if len(related) != 2 {
		t.Fatalf("expected 2 related entries, got %d", len(related))
	}
}

func TestStoreGetRelatedCycle(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	a := makeEntry("a", knowledge.CategoryRouting, 0.5)
	a.Relationships = []knowledge.KnowledgeID{"b"}
	_ = s.Set(a)

	b := makeEntry("b", knowledge.CategoryRouting, 0.5)
	b.Relationships = []knowledge.KnowledgeID{"a"} // cycle
	_ = s.Set(b)

	related, err := s.GetRelated("a", 5)
	if err != nil {
		t.Fatalf("GetRelated failed: %v", err)
	}
	if len(related) != 1 {
		t.Fatalf("expected 1 unique related (b), got %d", len(related))
	}
	if related[0].ID != "b" {
		t.Fatalf("expected ID 'b', got '%s'", related[0].ID)
	}
}

func TestStoreGetRelatedSelfCycle(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	a := makeEntry("a", knowledge.CategoryRouting, 0.5)
	a.Relationships = []knowledge.KnowledgeID{"a"} // self-reference
	_ = s.Set(a)

	related, err := s.GetRelated("a", 5)
	if err != nil {
		t.Fatalf("GetRelated failed: %v", err)
	}
	if len(related) != 0 {
		t.Fatalf("expected 0 related (self-cycle), got %d", len(related))
	}
}

func TestStoreGetRelatedNotFound(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	_, err := s.GetRelated("nonexistent", 5)
	if err != knowledge.ErrEntryNotFound {
		t.Errorf("expected ErrEntryNotFound, got %v", err)
	}
}

func TestStoreUpdateEntry(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	_ = s.Set(makeEntry("upd", knowledge.CategoryPerformance, 0.5))
	_ = s.Set(makeEntry("upd", knowledge.CategorySecurity, 0.9))

	entry, _ := s.Get("upd")
	if entry.Category != knowledge.CategorySecurity {
		t.Errorf("expected CategorySecurity after update, got %v", entry.Category)
	}
	if entry.Confidence != 0.9 {
		t.Errorf("expected confidence 0.9, got %f", entry.Confidence)
	}
}

func TestStoreConcurrentReadWrite(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			_ = s.Set(makeEntry("a", knowledge.CategoryPerformance, 0.5))
		}
		close(done)
	}()
	for i := 0; i < 100; i++ {
		_, _ = s.Get("a")
	}
	<-done
}

func TestStoreQueryMultipleCategories(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	_ = s.Set(makeEntry("p", knowledge.CategoryPerformance, 0.5))
	_ = s.Set(makeEntry("s", knowledge.CategorySecurity, 0.8))
	_ = s.Set(makeEntry("r", knowledge.CategoryRouting, 0.3))

	results, err := s.Query(knowledge.KnowledgeFilter{
		Categories: []knowledge.KnowledgeCategory{knowledge.CategoryPerformance, knowledge.CategorySecurity},
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}
}

func TestStoreQueryByTimeRange(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	now := time.Now()
	old := makeEntry("old", knowledge.CategoryPerformance, 0.5)
	old.Timestamp = now.Add(-10 * time.Hour)
	_ = s.Set(old)
	new := makeEntry("new", knowledge.CategoryPerformance, 0.8)
	new.Timestamp = now
	_ = s.Set(new)

	results, err := s.Query(knowledge.KnowledgeFilter{
		TimeRangeFrom: now.Add(-1 * time.Hour),
	})
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 recent result, got %d", len(results))
	}
	if results[0].ID != "new" {
		t.Errorf("expected ID 'new', got '%s'", results[0].ID)
	}
}

func TestStoreSnapshotRoundTrip(t *testing.T) {
	s := NewInMemoryKnowledgeStore()
	_ = s.Set(makeEntry("a", knowledge.CategoryConfig, 0.7))
	_ = s.Set(makeEntry("b", knowledge.CategoryExperience, 0.9))

	dir := t.TempDir()
	path := filepath.Join(dir, "test_snapshot.json")
	if err := s.SaveSnapshot(path); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	s2 := NewInMemoryKnowledgeStore()
	if err := s2.LoadSnapshot(path); err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}

	if s2.Size() != 2 {
		t.Errorf("expected size 2, got %d", s2.Size())
	}

	// Verify data integrity
	for _, id := range []knowledge.KnowledgeID{"a", "b"} {
		_, err := s2.Get(id)
		if err != nil {
			t.Errorf("Get %s after reload: %v", id, err)
		}
	}

	// Clean up
	os.Remove(path)
}
