package resilience

import (
	"testing"
)

func TestClassifierDefaultRules(t *testing.T) {
	c := NewFailureClassifier(3)

	tests := []struct {
		symptom        string
		expected       FailureCategory
		minConfidence  float64
	}{
		{"timeout", CategoryTransient, 0.8},
		{"connection_refused", CategoryTransient, 0.7},
		{"handshake_failed", CategoryTransient, 0.6},
		{"protocol_error", CategoryPermanent, 0.8},
		{"memory_pressure", CategoryResource, 0.8},
		{"oom", CategoryResource, 0.9},
		{"deadlock", CategoryBug, 0.9},
		{"permission_denied", CategorySecurity, 0.8},
		{"config_mismatch", CategoryConfigError, 0.8},
		{"plugin_crash", CategoryInternal, 0.7},
		{"network_partition", CategoryNetwork, 0.8},
		{"policy_deny", CategoryPolicy, 0.9},
		{"starvation", CategoryResource, 0.8},
		{"panic", CategoryBug, 0.95},
	}

	for _, tt := range tests {
		category, confidence, _ := c.Classify([]string{tt.symptom}, nil)
		if category != tt.expected {
			t.Errorf("symptom %q: expected category %v, got %v", tt.symptom, tt.expected, category)
		}
		if confidence < tt.minConfidence {
			t.Errorf("symptom %q: expected confidence >= %.2f, got %.2f", tt.symptom, tt.minConfidence, confidence)
		}
	}
}

func TestClassifierEmptySymptoms(t *testing.T) {
	c := NewFailureClassifier(3)
	category, confidence, _ := c.Classify(nil, nil)
	if category != CategoryInternal {
		t.Errorf("expected CategoryInternal for empty symptoms, got %v", category)
	}
	if confidence < 0.4 {
		t.Errorf("expected confidence >= 0.4, got %.2f", confidence)
	}
}

func TestClassifierUnknownSymptom(t *testing.T) {
	c := NewFailureClassifier(3)
	category, confidence, _ := c.Classify([]string{"weird_unknown_error"}, nil)
	if category != CategoryInternal {
		t.Errorf("expected CategoryInternal for unknown symptom, got %v", category)
	}
	if confidence < 0.0 {
		t.Errorf("expected confidence >= 0.0, got %.2f", confidence)
	}
}

func TestClassifierContextHints(t *testing.T) {
	c := NewFailureClassifier(3)

	tests := []struct {
		symptom   string
		context   map[string]string
		expected  FailureCategory
	}{
		{"unknown", map[string]string{"source": "network"}, CategoryNetwork},
		{"unknown", map[string]string{"source": "config"}, CategoryConfigError},
		{"unknown", map[string]string{"source": "security"}, CategorySecurity},
	}

	for _, tt := range tests {
		category, _, _ := c.Classify([]string{tt.symptom}, tt.context)
		if category != tt.expected {
			t.Errorf("symptom %q context %v: expected %v, got %v", tt.symptom, tt.context, tt.expected, category)
		}
	}
}

func TestClassifierCaseInsensitive(t *testing.T) {
	c := NewFailureClassifier(3)
	category, confidence, _ := c.Classify([]string{"TIMEOUT"}, nil)
	if category != CategoryTransient {
		t.Errorf("expected CategoryTransient for TIMEOUT, got %v", category)
	}
	if confidence < 0.8 {
		t.Errorf("expected confidence >= 0.8 for TIMEOUT, got %.2f", confidence)
	}
}

func TestClassifierRecoverableTransient(t *testing.T) {
	c := NewFailureClassifier(3)
	if !c.IsRecoverable(CategoryTransient, 10) {
		t.Error("expected Transient to be recoverable always")
	}
}

func TestClassifierRecoverableBugWithRepeat(t *testing.T) {
	c := NewFailureClassifier(3)
	if c.IsRecoverable(CategoryBug, 5) {
		t.Error("expected Bug with repeat >= maxRepeats to be non-recoverable")
	}
	if !c.IsRecoverable(CategoryBug, 2) {
		t.Error("expected Bug with repeat < maxRepeats to be recoverable")
	}
}

func TestClassifierRecoverableNonRecoverable(t *testing.T) {
	c := NewFailureClassifier(3)
	if c.IsRecoverable(CategoryNonRecoverable, 0) {
		t.Error("expected NonRecoverable to never be recoverable")
	}
}

func TestClassifierRepeatTracking(t *testing.T) {
	c := NewFailureClassifier(3)

	count := c.RecordFailure("comp-a")
	if count != 1 {
		t.Errorf("expected count=1, got %d", count)
	}

	count = c.RecordFailure("comp-a")
	if count != 2 {
		t.Errorf("expected count=2, got %d", count)
	}

	c.ResetRepeatCount("comp-a")
	count = c.GetRepeatCount("comp-a")
	if count != 0 {
		t.Errorf("expected count=0 after reset, got %d", count)
	}
}

func TestClassifierConcurrent(t *testing.T) {
	c := NewFailureClassifier(3)
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			c.Classify([]string{"timeout"}, nil)
			c.IsRecoverable(CategoryBug, c.GetRepeatCount("test"))
		}
		done <- struct{}{}
	}()
	go func() {
		for i := 0; i < 100; i++ {
			c.RecordFailure("test")
			c.ResetRepeatCount("test")
			c.AddRule(ClassificationRule{Pattern: "test", Category: CategoryInternal, Confidence: 0.5})
		}
		done <- struct{}{}
	}()
	<-done
	<-done
}

func TestClassifierMaxEntries(t *testing.T) {
	c := NewFailureClassifier(3)
	// Fill beyond max
	for i := 0; i < 15000; i++ {
		c.RecordFailure(string(rune('A' + (i % 26))))
	}
	if len(c.repeatCount) > c.maxEntries {
		t.Errorf("expected len <= %d, got %d", c.maxEntries, len(c.repeatCount))
	}
}

func TestClassifyWithRecoverability(t *testing.T) {
	c := NewFailureClassifier(3)
	result := c.ClassifyWithRecoverability([]string{"timeout"}, nil, "comp")
	if result.Category != CategoryTransient {
		t.Errorf("expected CategoryTransient, got %v", result.Category)
	}
	if !result.Recoverable {
		t.Error("expected timeout to be recoverable")
	}
	if result.Confidence < 0.8 {
		t.Errorf("expected confidence >= 0.8, got %.2f", result.Confidence)
	}
}
