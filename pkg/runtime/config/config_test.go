package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNewManager(t *testing.T) {
	m := NewManager("")
	if m == nil {
		t.Fatal("NewManager returned nil")
	}
	snap := m.Snapshot()
	if snap == nil {
		t.Fatal("Snapshot returned nil")
	}
}

func TestDefaultValues(t *testing.T) {
	m := NewManager("")
	if err := m.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	snap := m.Snapshot()
	if snap == nil {
		t.Fatal("Snapshot returned nil")
	}

	v := snap.GetString("runtime.log.level", "unknown")
	if v != "info" {
		t.Errorf("Expected default log level 'info', got '%s'", v)
	}

	workers := snap.GetInt("runtime.scheduler.workers", -1)
	if workers != 0 {
		t.Errorf("Expected default workers=0, got %d", workers)
	}
}

func TestFileSource(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fabric.toml")
	content := "runtime.log.level = debug\nruntime.scheduler.workers = 8\n"
	if err := os.WriteFile(cfgPath, []byte(content), 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	m := NewManager(cfgPath)
	if err := m.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	snap := m.Snapshot()
	level := snap.GetString("runtime.log.level", "unknown")
	if level != "debug" {
		t.Errorf("Expected 'debug', got '%s'", level)
	}

	workers := snap.GetInt("runtime.scheduler.workers", 0)
	if workers != 8 {
		t.Errorf("Expected 8 workers, got %d", workers)
	}
}

func TestEnvSource(t *testing.T) {
	os.Setenv("FABRIC_RUNTIME_SCHEDULER_WORKERS", "16")
	os.Setenv("FABRIC_RUNTIME_LOG_LEVEL", "warn")
	defer os.Unsetenv("FABRIC_RUNTIME_SCHEDULER_WORKERS")
	defer os.Unsetenv("FABRIC_RUNTIME_LOG_LEVEL")

	m := NewManager("")
	if err := m.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	snap := m.Snapshot()
	workers := snap.GetInt("runtime.scheduler.workers", 0)
	if workers != 16 {
		t.Errorf("Expected 16 from env, got %d", workers)
	}
}

func TestReload(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "fabric.toml")

	// Initial config
	if err := os.WriteFile(cfgPath, []byte("runtime.test.value = 1\n"), 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	m := NewManager(cfgPath)
	if err := m.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	// Update config
	if err := os.WriteFile(cfgPath, []byte("runtime.test.value = 42\n"), 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	if err := m.Reload(); err != nil {
		t.Fatalf("Reload failed: %v", err)
	}

	snap := m.Snapshot()
	v := snap.GetInt("runtime.test.value", 0)
	if v != 42 {
		t.Errorf("Expected 42 after reload, got %d", v)
	}
}

func TestRegisterSchema(t *testing.T) {
	m := NewManager("")
	if err := m.Init(); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	err := m.RegisterSchema(ConfigSchema{
		Component: "testcomp",
		Fields: map[string]FieldSchema{
			"required_field": {
				Required: true,
			},
		},
	})
	if err != nil {
		t.Fatalf("RegisterSchema failed: %v", err)
	}
}
