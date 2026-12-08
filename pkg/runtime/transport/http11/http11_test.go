package http11

import (
	"context"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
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
	if info.Name != "http" {
		t.Errorf("expected http, got %s", info.Name)
	}
	if info.Security != transport.SecurityNone {
		t.Errorf("unencrypted HTTP security = %v, want none", info.Security)
	}
}

func TestCapabilities(t *testing.T) {
	tr := New()
	caps := tr.Capabilities()
	if !caps.Reliable {
		t.Error("HTTP/1.1 should be reliable")
	}
	if caps.Encryption {
		t.Error("HTTP/1.1 must not advertise endpoint encryption")
	}
}

func TestHealth(t *testing.T) {
	tr := New()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	health := tr.Health(ctx)
	if health.Alive || health.Error == "" || health.Latency != 0 {
		t.Errorf("unprobed HTTP health = %+v", health)
	}
}

func TestDialListen(t *testing.T) {
	tr := New()
	ctx := context.Background()

	listener, err := tr.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer listener.Close()

	addr := listener.Addr().String()
	done := make(chan struct{})

	go func() {
		conn, aErr := listener.Accept(ctx)
		if aErr != nil {
			close(done)
			return
		}
		buf := make([]byte, 128)
		_, _ = conn.Read(buf)
		conn.Close()
		close(done)
	}()

	dialCtx, dialCancel := context.WithTimeout(ctx, 2*time.Second)
	defer dialCancel()
	conn, err := tr.Dial(dialCtx, addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	_, _ = conn.Write([]byte("hello"))
	conn.Close()
	<-done
}
