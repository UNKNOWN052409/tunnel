package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"go/format"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSurfaceDetectsRemovalButIgnoresPrivateImplementation(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "pkg", "example")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "example.go")
	write := func(source string) map[string]string {
		t.Helper()
		if err := os.WriteFile(file, []byte(source), 0644); err != nil {
			t.Fatal(err)
		}
		api, err := surface(root)
		if err != nil {
			t.Fatal(err)
		}
		return api
	}
	original := write("package example\ntype Public struct { Name string; hidden int }\nfunc (p *Public) Read(n int) string { return p.Name }\nconst ( hidden = iota; Visible )\n")
	private := write("package example\ntype Public struct { Name string; cache map[string]int }\nfunc (p *Public) Read(n int) string { panic(\"new private behavior\") }\nconst ( hidden = iota; Visible )\n")
	if !reflect.DeepEqual(original, private) {
		t.Fatal("private implementation changed the source API projection")
	}
	changed := write("package example\ntype Public struct { Name int }\nfunc (p *Public) Read(n string) string { return n }\nconst ( hidden = iota; inserted; Visible )\n")
	for _, key := range []string{"pkg/example/example.go:Public", "pkg/example/example.go:*Public.Read", "pkg/example/example.go:Visible"} {
		if original[key] == changed[key] || original[key] == "" {
			t.Fatalf("guard missed public field, signature, or iota change: %s", key)
		}
	}
	removed := write("package example\n")
	if len(removed) != 0 {
		t.Fatal("removed declarations remained in API projection")
	}
}

func TestDeadCandidatesKeepInterfaceAndToolchainHooks(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "pkg", "example")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	source := `package example
type hidden interface { run() }
type impl struct{}
func (impl) run() {}
//go:linkname hook runtime.external
func hook() {}
func tested() {}
func unused() {}
`
	if err := os.WriteFile(filepath.Join(dir, "example.go"), []byte(source), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "example_test.go"), []byte("package example\nfunc Example() { tested() }\n"), 0644); err != nil {
		t.Fatal(err)
	}
	candidates, err := deadCandidates(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].Name != "unused" {
		t.Fatalf("incorrect candidates: %+v", candidates)
	}
}

func TestPolicyGatesRejectContractViolations(t *testing.T) {
	for _, scenario := range []string{"format", "context", "api", "dead", "exact-debt"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			for _, dir := range []string{"pkg/example", "audit"} {
				if err := os.MkdirAll(filepath.Join(root, dir), 0755); err != nil {
					t.Fatal(err)
				}
			}
			write := func(name, text string) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0644); err != nil {
					t.Fatal(err)
				}
			}
			write("go.mod", "module example\n\ngo 1.26.3\n")
			write("pkg/example/example.go", "package example\n\nfunc Public() {}\n")
			write("AGENTS.md", "Cluster routing.\n")
			baseline := filepath.Join(root, "audit", "api.json")
			if err := check(root, baseline, true); err != nil {
				t.Fatal(err)
			}
			if err := check(root, baseline, false); err != nil {
				t.Fatal(err)
			}
			want := ""
			switch scenario {
			case "format", "exact-debt":
				bad := "package example\nfunc Public( ){ }\n"
				write("pkg/example/example.go", bad)
				want = "gofmt"
				if scenario == "exact-debt" {
					debt, err := json.Marshal(map[string]string{"pkg/example/example.go": fmt.Sprintf("%x", sha256.Sum256([]byte(bad)))})
					if err != nil {
						t.Fatal(err)
					}
					write("audit/format-debt.json", string(debt))
					if err := check(root, baseline, false); err != nil {
						t.Fatalf("unchanged formatting debt rejected: %v", err)
					}
					write("pkg/example/example.go", bad+"\n")
				}
			case "context":
				write("AGENTS.md", strings.Repeat("x", 801))
				want = "context budget"
			case "api":
				write("pkg/example/example.go", "package example\n\nfunc Public(n int) {}\n")
				want = "public API changed"
			case "dead":
				write("pkg/example/example.go", "package example\n\nfunc Public() {}\n\nfunc unused() {}\n")
				want = "unreferenced private function"
			}
			if err := check(root, baseline, false); err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("expected %q rejection, got %v", want, err)
			}
		})
	}
}

func reviewedEvolutionFixture(t *testing.T) (string, map[string]string, map[string]string, *apiEvolutionPolicy) {
	t.Helper()
	root := t.TempDir()
	for _, dir := range []string{"pkg/example", "audit"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0755); err != nil {
			t.Fatal(err)
		}
	}
	write := func(name, source string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, name), []byte(source), 0644); err != nil {
			t.Fatal(err)
		}
	}
	project := func(fields string) map[string]string {
		t.Helper()
		source, err := format.Source([]byte("package example\n\ntype Public struct { " + fields + " }\nfunc Other(n int) {}\n"))
		if err != nil {
			t.Fatal(err)
		}
		write("pkg/example/example.go", string(source))
		api, err := surface(root)
		if err != nil {
			t.Fatal(err)
		}
		return api
	}
	write("go.mod", "module example\n\ngo 1.26.3\n")
	write("AGENTS.md", "Cluster routing.\n")
	before := project("Name string `json:\"name\"`; Count int `json:\"count\"`")
	baseline, err := json.MarshalIndent(before, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	baseline = append(baseline, '\n')
	write("audit/api.json", string(baseline))
	after := project("Name string `json:\"name\"`; Status string `json:\"status\"`; Count int `json:\"count\"`")
	const symbol = "pkg/example/example.go:Public"
	policy := &apiEvolutionPolicy{
		SchemaVersion: 1, BaselineSHA256: fmt.Sprintf("%x", sha256.Sum256(baseline)),
		Evolutions: []apiEvolution{{
			Symbol: symbol, Kind: "additive_struct_fields",
			BeforeSHA256: declarationSHA256(before[symbol]), AfterSHA256: declarationSHA256(after[symbol]),
			Reason:              "Expose observed status while retaining the original fields.",
			CompatibilityImpact: "External unkeyed literals may stop compiling; JSON output gains a property.",
		}},
	}
	return root, before, after, policy
}

func writeReviewedEvolutionPolicy(t *testing.T, root string, policy *apiEvolutionPolicy) {
	t.Helper()
	data, err := json.MarshalIndent(policy, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "audit", "api-evolution.json"), append(data, '\n'), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestReviewedAdditiveAPIEvolution(t *testing.T) {
	root, before, after, policy := reviewedEvolutionFixture(t)
	now := time.Date(2026, time.December, 7, 12, 0, 0, 0, time.UTC)
	if failures := publicAPIFailures(before, after, policy.BaselineSHA256, nil, now); len(failures) != 1 || !strings.Contains(failures[0], "public API changed") {
		t.Fatalf("unreviewed addition was not rejected: %v", failures)
	}
	// An addition between retained fields is allowed; their relative order is preserved.
	policy.Evolutions[0].ExpiresAt = now.Add(time.Hour).Format(time.RFC3339)
	writeReviewedEvolutionPolicy(t, root, policy)
	loaded, err := readAPIEvolutionPolicy(root)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(policy, loaded) {
		t.Fatalf("policy did not round-trip: got %+v, want %+v", loaded, policy)
	}
	if failures := publicAPIFailures(before, after, policy.BaselineSHA256, loaded, now); len(failures) != 0 {
		t.Fatalf("exact reviewed addition rejected: %v", failures)
	}
}

func TestAPIEvolutionRejectsUnreviewedAndStalePins(t *testing.T) {
	const symbol = "pkg/example/example.go:Public"
	now := time.Date(2026, time.December, 7, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name   string
		mutate func(map[string]string, map[string]string, *apiEvolutionPolicy)
		want   string
	}{
		{"before_pin", func(_, _ map[string]string, p *apiEvolutionPolicy) {
			p.Evolutions[0].BeforeSHA256 = strings.Repeat("0", 64)
		}, "before declaration SHA-256"},
		{"after_pin", func(_, _ map[string]string, p *apiEvolutionPolicy) {
			p.Evolutions[0].AfterSHA256 = strings.Repeat("0", 64)
		}, "after declaration SHA-256"},
		{"baseline_file_pin", func(_, _ map[string]string, p *apiEvolutionPolicy) { p.BaselineSHA256 = strings.Repeat("0", 64) }, "baseline file SHA-256 mismatch"},
		{"expired", func(_, _ map[string]string, p *apiEvolutionPolicy) {
			p.Evolutions[0].ExpiresAt = now.Add(-time.Second).Format(time.RFC3339)
		}, "review expired"},
		{"expiry_boundary", func(_, _ map[string]string, p *apiEvolutionPolicy) {
			p.Evolutions[0].ExpiresAt = now.Format(time.RFC3339)
		}, "review expired"},
		{"invalid_expiry", func(_, _ map[string]string, p *apiEvolutionPolicy) { p.Evolutions[0].ExpiresAt = "later" }, "invalid review expiry"},
		{"further_addition", func(_, current map[string]string, _ *apiEvolutionPolicy) {
			current[symbol] = strings.Replace(current[symbol], "}", "\nExtra bool\n}", 1)
		}, "after declaration SHA-256"},
		{"other_symbol", func(_, current map[string]string, _ *apiEvolutionPolicy) {
			current["pkg/example/example.go:Other"] = "func Other(n string)"
		}, "public API changed: pkg/example/example.go:Other"},
		{"removed_symbol", func(_, current map[string]string, _ *apiEvolutionPolicy) { delete(current, symbol) }, "symbol missing"},
		{"unknown_symbol", func(_, _ map[string]string, p *apiEvolutionPolicy) {
			p.Evolutions[0].Symbol = "pkg/example/example.go:Unknown"
		}, "symbol missing"},
		{"reverted_source", func(original, current map[string]string, p *apiEvolutionPolicy) {
			current[symbol] = original[symbol]
			p.Evolutions[0].AfterSHA256 = declarationSHA256(current[symbol])
		}, "stale review"},
		{"removed_review", func(_, _ map[string]string, p *apiEvolutionPolicy) { p.Evolutions = nil }, "public API changed"},
		{"duplicate_review", func(_, _ map[string]string, p *apiEvolutionPolicy) {
			p.Evolutions = append(p.Evolutions, p.Evolutions[0])
		}, "duplicate symbol"},
		{"unknown_kind", func(_, _ map[string]string, p *apiEvolutionPolicy) { p.Evolutions[0].Kind = "anything" }, "unsupported evolution kind"},
		{"missing_reason", func(_, _ map[string]string, p *apiEvolutionPolicy) { p.Evolutions[0].Reason = " " }, "reason and compatibility impact"},
		{"missing_impact", func(_, _ map[string]string, p *apiEvolutionPolicy) { p.Evolutions[0].CompatibilityImpact = "" }, "reason and compatibility impact"},
		{"unknown_schema", func(_, _ map[string]string, p *apiEvolutionPolicy) { p.SchemaVersion++ }, "unsupported schema version"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, before, after, policy := reviewedEvolutionFixture(t)
			baselineSHA256 := policy.BaselineSHA256
			test.mutate(before, after, policy)
			failures := publicAPIFailures(before, after, baselineSHA256, policy, now)
			if len(failures) == 0 || !strings.Contains(strings.Join(failures, "\n"), test.want) {
				t.Fatalf("expected %q rejection, got %v", test.want, failures)
			}
		})
	}
}

func TestAPIEvolutionCannotApproveChangedOrRemovedFields(t *testing.T) {
	const symbol = "pkg/example/example.go:Public"
	tests := []struct {
		name, declaration, want string
	}{
		{"field_type", "Public struct { Name int `json:\"name\"`; Status string `json:\"status\"`; Count int `json:\"count\"` }", "existing field type or tag changed"},
		{"field_tag", "Public struct { Name string `json:\"renamed\"`; Status string `json:\"status\"`; Count int `json:\"count\"` }", "existing field type or tag changed"},
		{"removed_tag", "Public struct { Name string; Status string `json:\"status\"`; Count int `json:\"count\"` }", "existing field type or tag changed"},
		{"removed_field", "Public struct { Name string `json:\"name\"`; Status string `json:\"status\"` }", "existing field removed"},
		{"renamed_field", "Public struct { Label string `json:\"name\"`; Status string `json:\"status\"`; Count int `json:\"count\"` }", "existing field removed or reordered"},
		{"reordered_field", "Public struct { Count int `json:\"count\"`; Name string `json:\"name\"`; Status string `json:\"status\"` }", "existing field removed or reordered"},
		{"embedded_addition", "Public struct { Name string `json:\"name\"`; Count int `json:\"count\"`; Extra }", "new embedded field"},
		{"non_struct", "Public interface { Read() }", "only additive struct fields"},
		{"alias", "Public = struct { Name string; Status string; Count int }", "aliases and generic types"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, before, after, policy := reviewedEvolutionFixture(t)
			after[symbol] = test.declaration
			// Even a matching replacement after-pin cannot approve a destructive edit.
			policy.Evolutions[0].AfterSHA256 = declarationSHA256(after[symbol])
			failures := publicAPIFailures(before, after, policy.BaselineSHA256, policy, time.Time{})
			joined := strings.Join(failures, "\n")
			if !strings.Contains(joined, test.want) || !strings.Contains(joined, "public API changed: "+symbol) {
				t.Fatalf("expected destructive-edit rejection containing %q, got %v", test.want, failures)
			}
		})
	}
}

func TestAPIEvolutionPolicyRejectsUnknownOrTrailingJSON(t *testing.T) {
	root, _, _, policy := reviewedEvolutionFixture(t)
	data, err := json.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	for name, source := range map[string]string{
		"unknown_field": strings.TrimSuffix(string(data), "}") + ",\"unexpected\":true}",
		"trailing_json": string(data) + "\n{}",
		"malformed":     "{",
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(filepath.Join(root, "audit", "api-evolution.json"), []byte(source), 0644); err != nil {
				t.Fatal(err)
			}
			if _, err := readAPIEvolutionPolicy(root); err == nil {
				t.Fatal("invalid policy was accepted")
			}
		})
	}
}

func TestCheckUsesReviewedEvolutionWithoutOverwritingBaseline(t *testing.T) {
	root, _, _, policy := reviewedEvolutionFixture(t)
	baseline := filepath.Join(root, "audit", "api.json")
	original, err := os.ReadFile(baseline)
	if err != nil {
		t.Fatal(err)
	}
	writeReviewedEvolutionPolicy(t, root, policy)
	if err := check(root, baseline, false); err != nil {
		t.Fatalf("exact reviewed evolution rejected by check: %v", err)
	}
	file := filepath.Join(root, "pkg", "example", "example.go")
	source, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(strings.Replace(string(source), "Other(n int)", "Other(n string)", 1)), 0644); err != nil {
		t.Fatal(err)
	}
	if err := check(root, baseline, false); err == nil || !strings.Contains(err.Error(), "public API changed: pkg/example/example.go:Other") {
		t.Fatalf("check missed subsequent unreviewed API change: %v", err)
	}
	preserved, err := os.ReadFile(baseline)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(original, preserved) {
		t.Fatal("contract check overwrote the baseline")
	}
}

func TestRepositoryReviewedAPIEvolutionPins(t *testing.T) {
	root := filepath.Join("..", "..")
	data, err := os.ReadFile(filepath.Join(root, "audit", "public-api.json"))
	if err != nil {
		t.Fatal(err)
	}
	var original map[string]string
	if err := json.Unmarshal(data, &original); err != nil {
		t.Fatal(err)
	}
	current, err := surface(root)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := readAPIEvolutionPolicy(root)
	if err != nil || policy == nil {
		t.Fatalf("missing repository evolution policy: %v", err)
	}
	expectedReviewed := map[string]struct{}{
		"pkg/runtime/observability/recorder.go:PerformanceSample":   {},
		"pkg/runtime/observability/recorder.go:PerformanceSnapshot": {},
		"pkg/runtime/hotspot/core_types.go:InterfaceHealth":         {},
		"pkg/runtime/hotspot/core_types.go:OverlayHealth":           {},
		"pkg/runtime/hotspot/core_types.go:InterfaceScore":          {},
		"pkg/runtime/hotspot/estimator.go:ThermalState":             {},
		"pkg/runtime/hotspot/estimator.go:PowerState":               {},
	}
	if len(policy.Evolutions) != len(expectedReviewed) {
		t.Fatalf("expected exactly %d reviewed telemetry and hotspot evolutions, got %d", len(expectedReviewed), len(policy.Evolutions))
	}
	for _, review := range policy.Evolutions {
		if _, ok := expectedReviewed[review.Symbol]; !ok {
			t.Fatalf("unreviewed or duplicate repository evolution: %s", review.Symbol)
		}
		delete(expectedReviewed, review.Symbol)
		if !strings.Contains(review.CompatibilityImpact, "unkeyed") {
			t.Fatalf("missing unkeyed literal compatibility impact: %s", review.Symbol)
		}
	}
	if failures := publicAPIFailures(original, current, fmt.Sprintf("%x", sha256.Sum256(data)), policy, time.Now()); len(failures) != 0 {
		t.Fatalf("repository declaration pins or preserved baseline differ: %s", strings.Join(failures, "\n"))
	}
}
