package tls

import (
	"context"
	"crypto/tls"
	"testing"
	"time"
)

func TestNew(t *testing.T) {
	tr, err := New()
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}
	if tr == nil {
		t.Fatal("New() must not return nil")
	}
}

func TestInfo(t *testing.T) {
	tr, _ := New()
	info := tr.Info()
	if info.Name != "tls" {
		t.Errorf("expected tls, got %s", info.Name)
	}
}

func TestCapabilities(t *testing.T) {
	tr, _ := New()
	caps := tr.Capabilities()
	if !caps.Encryption {
		t.Error("TLS should support encryption")
	}
}

func TestHealth(t *testing.T) {
	tr, _ := New()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	health := tr.Health(ctx)
	if !health.Alive {
		t.Error("TLS Health should report alive")
	}
}

func TestWithConfig(t *testing.T) {
	cfg := &tls.Config{InsecureSkipVerify: true}
	tr, err := New(WithConfig(cfg))
	if err != nil {
		t.Fatalf("New with config failed: %v", err)
	}
	if tr == nil {
		t.Fatal("New must not return nil")
	}
}
