package config

import (
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
)

func rollbackRegressionManager(t *testing.T, first, current map[string]interface{}, historySize int) (*Manager, *ConfigSnapshot, *ConfigSnapshot) {
	t.Helper()
	m := NewManager("")
	t.Cleanup(m.Close)
	m.sources = []ConfigSource{DefaultSource{Defaults: first}}
	if err := m.Init(); err != nil {
		t.Fatal(err)
	}
	m.InitHistory(historySize)
	original := m.Snapshot()
	m.sources = []ConfigSource{DefaultSource{Defaults: current}}
	if err := m.ReloadWithReason("changed"); err != nil {
		t.Fatal(err)
	}
	return m, original, m.Snapshot()
}

func rollbackRegressionValues(s *ConfigSnapshot) map[string]interface{} {
	values := make(map[string]interface{}, len(s.values))
	for key, value := range s.values {
		values[key] = value.Value
	}
	return values
}

func TestRollbackRegressionRestoresFreshValidatedSnapshot(t *testing.T) {
	first := map[string]interface{}{"unit.name": "original", "unit.limit": 4, "unit.old": true, "unit.nil": nil}
	current := map[string]interface{}{"unit.name": "changed", "unit.limit": 9, "unit.new": "pending", "unit.nil": "filled"}
	m, original, changed := rollbackRegressionManager(t, first, current, 3)
	if err := m.RegisterSchema(ConfigSchema{
		Component: "unit",
		Fields: map[string]FieldSchema{
			"optional": {Default: 7},
			"limit": {Validation: func(value interface{}) error {
				if value.(int) <= 0 {
					return fmt.Errorf("limit must be positive")
				}
				return nil
			}},
		},
		Validator: func(s *ConfigSnapshot) error {
			if s.Get("unit.optional") != 7 {
				return fmt.Errorf("default missing before component validation")
			}
			return nil
		},
	}); err != nil {
		t.Fatal(err)
	}
	var notifications []*ConfigSnapshot
	m.OnChange("unit", func(s *ConfigSnapshot) { notifications = append(notifications, s) })
	if err := m.RollbackToVersion(1); err != nil {
		t.Fatal(err)
	}
	restored := m.Snapshot()
	want := map[string]interface{}{"unit.name": "original", "unit.limit": 4, "unit.old": true, "unit.nil": nil, "unit.optional": 7}
	if got := rollbackRegressionValues(restored); !reflect.DeepEqual(got, want) {
		t.Fatalf("restored values = %#v, want %#v", got, want)
	}
	if restored == original || restored == changed || m.Version() != 3 {
		t.Fatalf("rollback must publish a fresh snapshot at version 3; version = %d", m.Version())
	}
	for key, value := range restored.values {
		if value.Source != SourceDefault {
			t.Errorf("source for %s = %v, want default", key, value.Source)
		}
	}
	if len(notifications) != 1 || notifications[0] != restored {
		t.Fatal("rollback must notify exactly once with the published snapshot")
	}
	if latest := m.History().Latest(); latest.Version != 3 || latest.Snapshot != restored || latest.Reason != "rollback to 1" {
		t.Fatalf("rollback history entry = %+v", latest)
	}
	for i := 0; i < 4; i++ {
		if err := m.RollbackToVersion(m.History().Latest().Version); err != nil {
			t.Fatal(err)
		}
	}
	entries := m.History().List()
	if len(entries) != 3 || entries[0].Version != 7 || entries[2].Version != 5 || m.Version() != 7 {
		t.Fatalf("rollback history must stay bounded and monotonic: %+v, manager version %d", entries, m.Version())
	}
	if err := m.Reload(); err != nil {
		t.Fatal(err)
	}
	wantReload := map[string]interface{}{"unit.name": "changed", "unit.limit": 9, "unit.new": "pending", "unit.nil": "filled", "unit.optional": 7}
	if got := rollbackRegressionValues(m.Snapshot()); !reflect.DeepEqual(got, wantReload) || m.Version() != 8 || len(notifications) != 6 {
		t.Fatalf("subsequent reload must still use configured sources: %#v, version %d, notifications %d", got, m.Version(), len(notifications))
	}
	if !reflect.DeepEqual(rollbackRegressionValues(original), first) || !reflect.DeepEqual(rollbackRegressionValues(changed), current) {
		t.Fatal("rollback or schema defaults mutated an older snapshot")
	}
}

func TestRollbackRegressionRejectedRestoreDoesNotMutate(t *testing.T) {
	cases := []struct {
		name   string
		schema ConfigSchema
	}{
		{"required", ConfigSchema{Fields: map[string]FieldSchema{"required": {Required: true}}}},
		{"field-validator", ConfigSchema{Fields: map[string]FieldSchema{"limit": {Validation: func(value interface{}) error {
			if value.(int) < 5 {
				return fmt.Errorf("limit below current minimum")
			}
			return nil
		}}}}},
		{"component-validator", ConfigSchema{Validator: func(s *ConfigSnapshot) error {
			if s.Get("unit.name") == "original" {
				return fmt.Errorf("original configuration no longer permitted")
			}
			return nil
		}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			first := map[string]interface{}{"unit.name": "original", "unit.limit": 1}
			current := map[string]interface{}{"unit.name": "current", "unit.limit": 9, "unit.required": true}
			m, original, changed := rollbackRegressionManager(t, first, current, 4)
			tc.schema.Component = "unit"
			if err := m.RegisterSchema(tc.schema); err != nil {
				t.Fatal(err)
			}
			before := m.History().List()
			var notifications int
			m.OnChange("unit", func(*ConfigSnapshot) { notifications++ })
			for _, version := range []uint64{1, 0, 999} {
				if err := m.RollbackToVersion(version); err == nil {
					t.Fatalf("rollback to %d unexpectedly succeeded", version)
				}
				if m.Snapshot() != changed || m.Version() != 2 || notifications != 0 || !reflect.DeepEqual(m.History().List(), before) {
					t.Fatalf("rejected rollback to %d changed live state, history, version, or notifications", version)
				}
			}
			if !reflect.DeepEqual(rollbackRegressionValues(original), first) || !reflect.DeepEqual(rollbackRegressionValues(changed), current) {
				t.Fatal("failed rollback mutated a retained snapshot")
			}
		})
	}
}

func TestRollbackRegressionConcurrentReloadAndReaders(t *testing.T) {
	const iterations = 16
	first := map[string]interface{}{"unit.name": "original", "unit.limit": 1}
	current := map[string]interface{}{"unit.name": "current", "unit.limit": 9}
	m, original, changed := rollbackRegressionManager(t, first, current, iterations+2)
	var notifications int64
	m.OnChange("unit", func(*ConfigSnapshot) { atomic.AddInt64(&notifications, 1) })
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			if err := m.RollbackToVersion(1); err != nil {
				t.Errorf("concurrent rollback: %v", err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			if err := m.Reload(); err != nil {
				t.Errorf("concurrent reload: %v", err)
			}
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations*16; i++ {
			got := rollbackRegressionValues(m.Snapshot())
			if !reflect.DeepEqual(got, first) && !reflect.DeepEqual(got, current) {
				t.Errorf("reader saw a partial configuration: %#v", got)
				return
			}
		}
	}()
	wg.Wait()
	if got := m.Version(); got != 2+2*iterations {
		t.Fatalf("manager version = %d, want %d", got, 2+2*iterations)
	}
	if got := atomic.LoadInt64(&notifications); got != 2*iterations {
		t.Fatalf("notifications = %d, want %d", got, 2*iterations)
	}
	entries := m.History().List()
	if len(entries) != iterations+2 || entries[0].Version != iterations+2 {
		t.Fatalf("concurrent history lost a rollback: %+v", entries)
	}
	if !reflect.DeepEqual(rollbackRegressionValues(original), first) || !reflect.DeepEqual(rollbackRegressionValues(changed), current) {
		t.Fatal("concurrent restore mutated a retained snapshot")
	}
}
