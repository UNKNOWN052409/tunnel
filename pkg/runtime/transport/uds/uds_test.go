package uds

import (
	"context"
	"os"
	"path/filepath"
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
	if info.Name != "uds" {
		t.Errorf("expected uds, got %s", info.Name)
	}
}

func TestCapabilities(t *testing.T) {
	tr := New()
	caps := tr.Capabilities()
	if !caps.Reliable {
		t.Error("UDS should be reliable")
	}
}

func TestHealth(t *testing.T) {
	tr := New()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	health := tr.Health(ctx)
	if !health.Alive {
		t.Error("UDS Health should report alive")
	}
}

func TestDialListenRoundTrip(t *testing.T) {
	tr := New()
	ctx := context.Background()
	sockPath := filepath.Join(os.TempDir(), "fabric-test-uds.sock")
	// Remove leftover socket
	os.Remove(sockPath)
	defer os.Remove(sockPath)

	listener, err := tr.Listen(ctx, sockPath)
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer listener.Close()

	done := make(chan struct{})
	go func() {
		conn, aErr := listener.Accept(ctx)
		if aErr != nil {
			close(done)
			return
		}
		buf := make([]byte, 64)
		n, _ := conn.Read(buf)
		if string(buf[:n]) != "hello" {
			t.Logf("expected 'hello', got %q", string(buf[:n]))
		}
		conn.Close()
		close(done)
	}()

	dialCtx, dialCancel := context.WithTimeout(ctx, 2*time.Second)
	defer dialCancel()
	conn, err := tr.Dial(dialCtx, sockPath)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	_, _ = conn.Write([]byte("hello"))
	conn.Close()
	<-done
}
