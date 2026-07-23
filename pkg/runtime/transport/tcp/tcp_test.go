package tcp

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
	if info.Name != "tcp" {
		t.Errorf("expected tcp, got %s", info.Name)
	}
}

func TestCapabilities(t *testing.T) {
	tr := New()
	caps := tr.Capabilities()
	if !caps.Reliable {
		t.Error("TCP should be reliable")
	}
	if caps.Datagram {
		t.Error("TCP should not be datagram")
	}
}

func TestHealth(t *testing.T) {
	tr := New()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	health := tr.Health(ctx)
	if !health.Alive {
		t.Error("TCP Health should report alive (loopback)")
	}
}

func TestWithOptions(t *testing.T) {
	tr := New(WithKeepAlive(15*time.Second), WithDialTimeout(5*time.Second))
	if tr == nil {
		t.Fatal("New with options must not return nil")
	}
}

func TestDialListenRoundTrip(t *testing.T) {
	tr := New()
	ctx := context.Background()
	// Listen on ephemeral port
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
			t.Logf("Accept error: %v", aErr)
			close(done)
			return
		}
		buf := make([]byte, 32)
		n, _ := conn.Read(buf)
		if string(buf[:n]) != "hello" {
			t.Logf("expected 'hello', got %q", string(buf[:n]))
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
	_, _ = conn.Write([]byte("hello"))
	conn.Close()

	<-done
}
