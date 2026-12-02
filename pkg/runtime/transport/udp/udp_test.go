package udp

import (
	"context"
	"testing"
	"time"
)

func TestNewDefault(t *testing.T) {
	tr := New()
	if tr == nil {
		t.Fatal("New must not return nil")
	}
}

func TestInfo(t *testing.T) {
	tr := New()
	info := tr.Info()
	if info.Name != "udp" {
		t.Errorf("expected udp, got %s", info.Name)
	}
}

func TestCapabilities(t *testing.T) {
	tr := New()
	caps := tr.Capabilities()
	if caps.Datagram != true {
		t.Error("UDP should be datagram")
	}
}

func TestHealth(t *testing.T) {
	tr := New()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	health := tr.Health(ctx)
	if !health.Alive {
		t.Error("UDP Health should report alive")
	}
}

func TestDialListenRoundTrip(t *testing.T) {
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
		buf := make([]byte, 64)
		n, rErr := conn.Read(buf)
		if rErr != nil {
			t.Logf("Read error: %v", rErr)
		} else if string(buf[:n]) != "ping" {
			t.Logf("expected 'ping', got %q", string(buf[:n]))
		}
		conn.Close()
		close(done)
	}()

	dialCtx, dialCancel := context.WithTimeout(ctx, 2*time.Second)
	defer dialCancel()
	conn, err := tr.Dial(dialCtx, addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	_, _ = conn.Write([]byte("ping"))
	conn.Close()
	<-done
}
