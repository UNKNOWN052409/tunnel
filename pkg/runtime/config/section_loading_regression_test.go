package config

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func TestFileSourceSectionQualification(t *testing.T) {
	cases := []struct {
		name string
		text string
	}{
		{
			name: "flat dotted keys",
			text: "runtime.scheduler.workers = 6\nruntime.task.deadline = \"37s\"\ntransport.tcp.port = 8123\n",
		},
		{
			name: "documented runtime section",
			text: "[runtime]\nscheduler.workers = 6\ntask.deadline = \"37s\"\n[transport.tcp]\nport = 8123\n",
		},
		{
			name: "nested sections",
			text: "[runtime.scheduler]\nworkers = 6\n[runtime.task]\ndeadline = '37s'\n[transport.tcp]\nport = 8123\n",
		},
		{
			name: "flat key then independent sections",
			text: "transport.tcp.port = 8123\n[runtime.scheduler] # workers\nworkers = 6\n[ runtime . task ] // deadline\ndeadline = \"37s\"\n",
		},
	}
	want := map[string]interface{}{
		"runtime.scheduler.workers": "6",
		"runtime.task.deadline":     "37s",
		"transport.tcp.port":        "8123",
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "fabric.toml")
			if err := os.WriteFile(path, []byte(tc.text), 0600); err != nil {
				t.Fatal(err)
			}
			got, err := (FileSource{Path: path}).Load()
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("fully qualified configuration = %#v, want %#v", got, want)
			}
		})
	}
}

func TestSectionedConfigSchemaAndReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fabric.toml")
	text := "[runtime]\nscheduler.workers = 6\ntask.deadline = \"37s\"\nlabel = \"section-qualified\"\n"
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	m := NewManager(path)
	defer m.Close()
	// Isolate file/default precedence from the test runner's environment.
	m.sources = []ConfigSource{DefaultSource{Defaults: defaultConfig()}, FileSource{Path: path}}
	if err := m.RegisterSchema(ConfigSchema{
		Component: "runtime",
		Fields: map[string]FieldSchema{
			"scheduler.workers": {Required: true},
			"task.deadline":     {Required: true},
			"label":             {Required: true},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.Init(); err != nil {
		t.Fatalf("documented section must satisfy qualified schema: %v", err)
	}
	before := m.Snapshot()
	if got := before.GetInt("runtime.scheduler.workers", -1); got != 6 {
		t.Fatalf("sectioned worker override = %d, want 6", got)
	}
	if got := before.GetDuration("runtime.task.deadline", 0); got != 37*time.Second {
		t.Fatalf("sectioned deadline override = %v, want 37s", got)
	}
	if before.values["runtime.scheduler.workers"].Source != SourceFile {
		t.Fatal("sectioned worker override lost file provenance")
	}
	flat := "runtime.scheduler.workers = 2\nruntime.task.deadline = \"19s\"\nruntime.label = \"flat-compatible\"\n"
	if err := os.WriteFile(path, []byte(flat), 0600); err != nil {
		t.Fatal(err)
	}
	if err := m.Reload(); err != nil {
		t.Fatal(err)
	}
	after := m.Snapshot()
	if got := after.GetInt("runtime.scheduler.workers", -1); got != 2 {
		t.Fatalf("flat worker override after reload = %d, want 2", got)
	}
	if got := after.GetDuration("runtime.task.deadline", 0); got != 19*time.Second {
		t.Fatalf("flat deadline override after reload = %v, want 19s", got)
	}
	if got := after.GetString("runtime.label", ""); got != "flat-compatible" {
		t.Fatalf("flat label after reload = %q", got)
	}
	if before.GetInt("runtime.scheduler.workers", -1) != 6 || before.GetDuration("runtime.task.deadline", 0) != 37*time.Second {
		t.Fatal("reload mutated the previous immutable snapshot")
	}
}

func TestFileSourceRejectsUnsupportedSections(t *testing.T) {
	for _, header := range []string{
		"[]",
		"[runtime",
		"[[runtime]]",
		"[runtime] trailing text",
		"[runtime..scheduler]",
		"[\"runtime\"]",
	} {
		t.Run(header, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "fabric.toml")
			text := "[runtime]\nscheduler.workers = 6\n" + header + "\nworkers = 99\n"
			if err := os.WriteFile(path, []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := (FileSource{Path: path}).Load(); err == nil {
				t.Fatal("unsupported section must fail rather than reuse the preceding section")
			}
		})
	}
}
