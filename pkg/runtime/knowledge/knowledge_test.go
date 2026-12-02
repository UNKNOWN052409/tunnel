package knowledge

import (
	"testing"
	"time"
)

func TestKnowledgeCategoryString(t *testing.T) {
	tests := []struct {
		kc   KnowledgeCategory
		want string
	}{
		{CategoryPerformance, "performance"},
		{CategorySecurity, "security"},
		{CategoryRouting, "routing"},
		{CategoryResource, "resource"},
		{CategoryTransport, "transport"},
		{CategoryConfig, "config"},
		{CategoryExperience, "experience"},
		{KnowledgeCategory(99), "unknown"},
	}
	for _, tc := range tests {
		got := tc.kc.String()
		if got != tc.want {
			t.Errorf("KnowledgeCategory(%d).String() = %q, want %q", tc.kc, got, tc.want)
		}
	}
}

func TestDecisionVerdictString(t *testing.T) {
	tests := []struct {
		dv   DecisionVerdict
		want string
	}{
		{VerdictAllow, "ALLOW"},
		{VerdictDeny, "DENY"},
		{VerdictDefer, "DEFER"},
		{VerdictEscalate, "ESCALATE"},
		{VerdictNoop, "NOOP"},
		{VerdictReject, "REJECT"},
		{DecisionVerdict(99), "UNKNOWN"},
	}
	for _, tc := range tests {
		got := tc.dv.String()
		if got != tc.want {
			t.Errorf("DecisionVerdict(%d).String() = %q, want %q", tc.dv, got, tc.want)
		}
	}
}

func TestKnowledgeError(t *testing.T) {
	err := &KnowledgeError{
		Code:    "ENTRY_NOT_FOUND",
		Message: "entry not found in store",
	}
	if err.Error() != "ENTRY_NOT_FOUND: entry not found in store" {
		t.Errorf("unexpected error: %s", err.Error())
	}
}

func TestSentinelError(t *testing.T) {
	if ErrEntryNotFound == nil {
		t.Fatal("ErrEntryNotFound must not be nil")
	}
	if ErrEngineNotStarted == nil {
		t.Fatal("ErrEngineNotStarted must not be nil")
	}
}

func TestDecisionRegistryNew(t *testing.T) {
	reg := NewDecisionRegistry(100)
	if reg == nil {
		t.Fatal("NewDecisionRegistry must not return nil")
	}
}

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Retention != 24*time.Hour {
		t.Errorf("expected 24h retention, got %v", cfg.Retention)
	}
	if !cfg.Enabled {
		t.Error("DefaultConfig should have Enabled=true")
	}
}
