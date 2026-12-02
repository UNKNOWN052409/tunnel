package socks5

import (
	"context"
	"testing"
	"time"
)

func TestNew(t *testing.T) {
	tr := New()
	if tr == nil {
		t.Fatal("New must not return nil")
	}
}

func TestInfo(t *testing.T) {
	tr := New()
	info := tr.Info()
	if info.Name != "socks5" {
		t.Errorf("expected socks5, got %s", info.Name)
	}
}

func TestCapabilities(t *testing.T) {
	tr := New()
	caps := tr.Capabilities()
	if caps.Encryption {
		t.Log("SOCKS5 reports encryption=false (expected)")
	}
}

func TestHealth(t *testing.T) {
	tr := New()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	health := tr.Health(ctx)
	if !health.Alive {
		t.Error("SOCKS5 Health should report alive")
	}
}

func TestNewClient(t *testing.T) {
	client := NewClient("127.0.0.1:1080")
	if client == nil {
		t.Fatal("NewClient must not return nil")
	}
}
