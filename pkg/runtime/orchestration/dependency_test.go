package orchestration

import (
	"testing"
)

func TestVersionParsing(t *testing.T) {
	v, err := ParseVersion("1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	if v.Major != 1 || v.Minor != 2 || v.Patch != 3 {
		t.Errorf("expected 1.2.3, got %s", v)
	}

	_, err = ParseVersion("invalid")
	if err == nil {
		t.Error("expected error for invalid version")
	}

	_, err = ParseVersion("")
	if err == nil {
		t.Error("expected error for empty version")
	}

	// Two-part version
	v, err = ParseVersion("3.4")
	if err != nil {
		t.Fatal(err)
	}
	if v.Major != 3 || v.Minor != 4 || v.Patch != 0 {
		t.Errorf("expected 3.4.0, got %s", v)
	}
}

func TestVersionCompare(t *testing.T) {
	tests := []struct {
		a, b string
		want int
	}{
		{"1.0.0", "1.0.0", 0},
		{"2.0.0", "1.0.0", 1},
		{"1.0.0", "2.0.0", -1},
		{"1.2.0", "1.1.0", 1},
		{"1.1.0", "1.2.0", -1},
		{"1.1.1", "1.1.0", 1},
		{"1.1.0", "1.1.1", -1},
		{"2.0", "1.9.9", 1},
	}

	for _, tc := range tests {
		a, err := ParseVersion(tc.a)
		if err != nil {
			t.Fatal(err)
		}
		b, err := ParseVersion(tc.b)
		if err != nil {
			t.Fatal(err)
		}
		got := a.Compare(b)
		if got != tc.want {
			t.Errorf("Compare(%s, %s) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func TestVersionRange(t *testing.T) {
	minVer, _ := ParseVersion("1.0.0")
	maxVer, _ := ParseVersion("2.0.0")
	r := VersionRange{Min: minVer, Max: maxVer}

	tests := []struct {
		ver   string
		want  bool
	}{
		{"1.0.0", true},
		{"1.5.0", true},
		{"2.0.0", true},
		{"0.9.0", false},
		{"2.0.1", false},
		{"3.0.0", false},
	}

	for _, tc := range tests {
		v, _ := ParseVersion(tc.ver)
		got := r.Contains(v)
		if got != tc.want {
			t.Errorf("Range(%s) = %v, want %v", tc.ver, got, tc.want)
		}
	}
}

func TestDependencyRegistryBasic(t *testing.T) {
	r := NewDependencyRegistry()
	r.RegisterCapability("io_uring")

	spec := DependencySpec{
		Capability: "io_uring",
		Type:       DependencyHard,
	}

	r.RegisterNodeDeps("node-a", []DependencySpec{spec})
	result := r.ResolveDeps("node-a")
	if !result.AllSatisfied {
		t.Error("expected dep to be satisfied")
	}

	// Missing capability
	r.UnregisterCapability("io_uring")
	result2 := r.ResolveDeps("node-a")
	if result2.AllSatisfied {
		t.Error("expected dep to be unsatisfied")
	}
}

func TestDependencyRegistryVersion(t *testing.T) {
	r := NewDependencyRegistry()
	ver, _ := ParseVersion("2.0.0")
	r.SetComponentVersion("my-component", ver)

	spec := DependencySpec{
		Component:  "my-component",
		MinVersion: "1.5.0",
		MaxVersion: "3.0.0",
		Type:       DependencyHard,
	}

	r.RegisterNodeDeps("node-b", []DependencySpec{spec})
	result := r.ResolveDeps("node-b")
	if !result.AllSatisfied {
		t.Error("expected version dep to be satisfied")
	}

	// Version too low
	spec2 := DependencySpec{
		Component:  "my-component",
		MinVersion: "3.0.0",
		Type:       DependencyHard,
	}
	r.RegisterNodeDeps("node-c", []DependencySpec{spec2})
	result2 := r.ResolveDeps("node-c")
	if result2.AllSatisfied {
		t.Error("expected version dep to be unsatisfied")
	}
}

func TestDependencyTypes(t *testing.T) {
	r := NewDependencyRegistry()

	// Missing hard dep fails
	hard := DependencySpec{Component: "missing", Type: DependencyHard}
	r.RegisterNodeDeps("node-a", []DependencySpec{hard})
	result := r.ResolveDeps("node-a")
	if result.AllSatisfied {
		t.Error("expected hard dep to fail")
	}

	// Missing soft dep succeeds
	soft := DependencySpec{Component: "missing", Type: DependencySoft}
	r.RegisterNodeDeps("node-b", []DependencySpec{soft})
	result2 := r.ResolveDeps("node-b")
	if !result2.AllSatisfied {
		t.Error("expected soft dep to succeed")
	}

	// Missing optional dep succeeds
	opt := DependencySpec{Component: "missing", Type: DependencyOptional}
	r.RegisterNodeDeps("node-c", []DependencySpec{opt})
	result3 := r.ResolveDeps("node-c")
	if !result3.AllSatisfied {
		t.Error("expected optional dep to succeed")
	}
}

func TestCircularDepDetection(t *testing.T) {
	r := NewDependencyRegistry()

	// A depends on B, B depends on A
	r.RegisterNodeDeps("a", []DependencySpec{{Component: "b", Type: DependencyHard}})
	r.RegisterNodeDeps("b", []DependencySpec{{Component: "a", Type: DependencyHard}})

	// DetectCircularDeps checks component-level dependencies
	err := r.DetectCircularDeps()
	if err == nil {
		t.Error("expected circular dependency error")
	}
}
