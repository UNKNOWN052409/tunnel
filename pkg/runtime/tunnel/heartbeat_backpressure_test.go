package tunnel

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// FWD-ADV-002: net.Pipe makes the outbound Write block until Close. This is
// an in-process mux regression fixture, not evidence about an external network.
type heartbeatBlockedConn struct {
	net.Conn
	writeStarted chan struct{}
	writeOnce    sync.Once
}

func (c *heartbeatBlockedConn) Write(p []byte) (int, error) {
	c.writeOnce.Do(func() { close(c.writeStarted) })
	return c.Conn.Write(p)
}
func (c *heartbeatBlockedConn) Flush() error { return nil }

type heartbeatBackpressureFixture struct {
	mux   *multiplexer
	peer  net.Conn
	exits []<-chan struct{}
}

func newHeartbeatBackpressureFixture(t *testing.T, interval time.Duration) *heartbeatBackpressureFixture {
	t.Helper()
	local, peer := net.Pipe()
	conn := &heartbeatBlockedConn{Conn: local, writeStarted: make(chan struct{})}
	m := newMultiplexer(conn, func(m *multiplexer) {
		m.keepalive = false // Tests start and join the heartbeat goroutine explicitly.
		m.heartbeatInterval = interval
		m.heartbeatTimeout = time.Hour // Failure must come from outbound backpressure, not idle expiry.
	})
	f := &heartbeatBackpressureFixture{mux: m, peer: peer}
	t.Cleanup(func() {
		_ = m.Close()
		_ = peer.Close()
		for _, done := range append([]<-chan struct{}{m.readDone, m.writeDone}, f.exits...) {
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Error("backpressure fixture left a goroutine blocked after Close")
				return
			}
		}
	})
	pong := frame{id: controlChannelID, flags: flagDATA, payload: []byte{ctrlPong}}
	m.controlCh <- pong
	m.Start()
	heartbeatAwaitSignal(t, "blocked outbound Write", conn.writeStarted)
	// Seed exactly the valid PONG frames an incoming PING burst would queue.
	// The writer cannot drain this queue because the peer never reads.
	for i := 0; i < cap(m.controlCh); i++ {
		m.controlCh <- pong
	}
	if len(m.controlCh) != 256 {
		t.Fatalf("fixture did not saturate the production control queue: %d", len(m.controlCh))
	}
	return f
}

func (f *heartbeatBackpressureFixture) task(fn func() error) <-chan error {
	result := make(chan error, 1)
	exited := make(chan struct{})
	f.exits = append(f.exits, exited)
	go func() {
		defer close(exited)
		result <- fn()
	}()
	return result
}

func (f *heartbeatBackpressureFixture) channel() *channel {
	m := f.mux
	m.mu.Lock()
	defer m.mu.Unlock()
	ch := m.makeChannel(1)
	ch.generation = 1
	m.channels[ch.id] = ch
	return ch
}

func heartbeatAwaitSignal(t *testing.T, operation string, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("%s remained blocked", operation)
	}
}

func heartbeatAwaitError(t *testing.T, operation string, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(2 * time.Second):
		t.Fatalf("%s remained blocked", operation)
		return nil
	}
}

func TestHeartbeatControlBackpressureClosesBlockedMux(t *testing.T) {
	f := newHeartbeatBackpressureFixture(t, 10*time.Millisecond)
	ch := f.channel()
	reading := f.task(func() error { _, err := ch.Read(make([]byte, 1)); return err })
	writing := f.task(func() error { _, err := ch.Write([]byte{1}); return err })
	flushing := f.task(ch.Flush)
	heartbeat := f.task(func() error { f.mux.heartbeatLoop(); return nil })
	// On the pre-repair channel.go the ticker blocks trying to queue its first
	// PING and never closes the mux. Cleanup still releases all test goroutines.
	heartbeatAwaitSignal(t, "heartbeat fail-closed shutdown", f.mux.closeCh)
	if !errors.Is(f.mux.failure(), ErrFlowControlBlocked) {
		t.Fatalf("expected control backpressure failure, got %v", f.mux.failure())
	}
	for name, done := range map[string]<-chan error{"Read": reading, "Write": writing, "Flush": flushing} {
		if err := heartbeatAwaitError(t, name, done); err == nil {
			t.Fatalf("%s reported success after session failure", name)
		}
	}
	if err := heartbeatAwaitError(t, "heartbeat goroutine exit", heartbeat); err != nil {
		t.Fatal(err)
	}
	heartbeatAwaitSignal(t, "read loop exit", f.mux.readDone)
	heartbeatAwaitSignal(t, "write loop exit", f.mux.writeDone)
}

func TestReadLoopPongBackpressureClosesWithoutKeepalive(t *testing.T) {
	f := newHeartbeatBackpressureFixture(t, 10*time.Millisecond)
	ping := make([]byte, frameHeaderSize+1)
	binary.BigEndian.PutUint32(ping, uint32(len(ping)))
	ping[5] = flagDATA
	ping[frameHeaderSize] = ctrlPing
	if err := f.peer.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := f.peer.Write(ping); err != nil || n != len(ping) {
		t.Fatalf("deliver incoming PING: %d %v", n, err)
	}
	heartbeatAwaitSignal(t, "read-loop PONG enqueue deadline", f.mux.closeCh)
	if !errors.Is(f.mux.failure(), ErrFlowControlBlocked) {
		t.Fatalf("PONG backpressure failure was not propagated: %v", f.mux.failure())
	}
	heartbeatAwaitSignal(t, "read loop exit", f.mux.readDone)
	heartbeatAwaitSignal(t, "write loop exit", f.mux.writeDone)
}

func TestControlBackpressureBudgetSurvivesDeadlineChanges(t *testing.T) {
	f := newHeartbeatBackpressureFixture(t, 20*time.Millisecond)
	ch := f.channel()
	changing := f.task(func() error {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-f.mux.closeCh:
				return nil
			case <-ticker.C:
				_ = ch.SetReadDeadline(time.Now().Add(time.Hour))
			}
		}
	})
	queued := f.task(func() error {
		return f.mux.enqueue(context.Background(), frame{id: ch.id, generation: ch.generation, flags: flagCRD,
			payload: []byte{0, 0, 0, 1}}, ch.closeCh, func() (time.Time, <-chan struct{}) { return ch.deadlineState(true) })
	})
	if err := heartbeatAwaitError(t, "credit enqueue with changing deadlines", queued); !errors.Is(err, ErrFlowControlBlocked) {
		t.Fatalf("control enqueue returned %v", err)
	}
	heartbeatAwaitSignal(t, "fixed control budget shutdown", f.mux.closeCh)
	if err := heartbeatAwaitError(t, "deadline updater exit", changing); err != nil {
		t.Fatal(err)
	}
}

func TestControlBackpressureEnqueueCancellationAndDeadline(t *testing.T) {
	for _, operation := range []string{"context cancel", "deadline change"} {
		t.Run(operation, func(t *testing.T) {
			f := newHeartbeatBackpressureFixture(t, time.Hour)
			ch := f.channel()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			entered := make(chan struct{})
			var once sync.Once
			queued := f.task(func() error {
				return f.mux.enqueue(ctx, frame{id: controlChannelID, flags: flagDATA, payload: []byte{ctrlPing}}, nil,
					func() (time.Time, <-chan struct{}) {
						d, changed := ch.deadlineState(false)
						once.Do(func() { close(entered) })
						return d, changed
					})
			})
			heartbeatAwaitSignal(t, "enqueue entry", entered)
			want := context.Canceled
			if operation == "context cancel" {
				cancel()
			} else {
				want = os.ErrDeadlineExceeded
				_ = ch.SetWriteDeadline(time.Now().Add(-time.Second))
			}
			if err := heartbeatAwaitError(t, operation, queued); !errors.Is(err, want) {
				t.Fatalf("want %v, got %v", want, err)
			}
			if atomic.LoadInt32(&f.mux.closed) != 0 {
				t.Fatalf("caller cancellation/deadline closed the session: %v", f.mux.failure())
			}
		})
	}
}

func TestControlBackpressureCloseAndCancelReleaseGracefulWaiters(t *testing.T) {
	for _, operation := range []string{"Close", "owner context cancel"} {
		t.Run(operation, func(t *testing.T) {
			f := newHeartbeatBackpressureFixture(t, time.Hour)
			ch := f.channel()
			for i := 0; i < cap(f.mux.writeCh); i++ {
				f.mux.writeCh <- frame{id: ch.id, generation: ch.generation, flags: flagDATA, payload: []byte{1}}
			}
			fin := f.task(ch.CloseWrite)
			flush := f.task(ch.Flush)
			reading := f.task(func() error { _, err := ch.Read(make([]byte, 1)); return err })
			if operation == "Close" {
				if err := heartbeatAwaitError(t, "explicit Close", f.task(f.mux.Close)); err != nil {
					t.Fatal(err)
				}
			} else {
				// The owner ties context cancellation to mux Close, as the session owner does.
				ctx, cancel := context.WithCancel(context.Background())
				closed := f.task(func() error { <-ctx.Done(); return f.mux.Close() })
				cancel()
				if err := heartbeatAwaitError(t, "owner cancellation", closed); err != nil {
					t.Fatal(err)
				}
			}
			for name, done := range map[string]<-chan error{"CloseWrite": fin, "Flush": flush, "Read": reading} {
				if err := heartbeatAwaitError(t, name, done); err == nil {
					t.Fatalf("%s reported success with an unwritable closed peer", name)
				}
			}
			heartbeatAwaitSignal(t, "read loop exit", f.mux.readDone)
			heartbeatAwaitSignal(t, "write loop exit", f.mux.writeDone)
		})
	}
}

func TestCloseWriteDeadlineUnderControlBackpressure(t *testing.T) {
	f := newHeartbeatBackpressureFixture(t, time.Hour)
	ch := f.channel()
	for i := 0; i < cap(f.mux.writeCh); i++ {
		f.mux.writeCh <- frame{id: ch.id, generation: ch.generation, flags: flagDATA, payload: []byte{1}}
	}
	_ = ch.SetWriteDeadline(time.Now().Add(20 * time.Millisecond))
	if err := heartbeatAwaitError(t, "graceful FIN deadline", f.task(ch.CloseWrite)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("CloseWrite returned %v", err)
	}
	if atomic.LoadInt32(&f.mux.closed) != 0 {
		t.Fatalf("ordered FIN deadline unexpectedly aborted the session: %v", f.mux.failure())
	}
}

func TestControlBackpressureBudgetCappedWithoutKeepalive(t *testing.T) {
	f := newHeartbeatBackpressureFixture(t, time.Hour)
	queued := f.task(func() error { return f.mux.enqueueFrame(controlChannelID, flagDATA, []byte{ctrlPing}) })
	if err := heartbeatAwaitError(t, "control budget with keepalive disabled and long interval", queued); !errors.Is(err, ErrFlowControlBlocked) {
		t.Fatalf("control enqueue returned %v", err)
	}
	heartbeatAwaitSignal(t, "bounded control shutdown", f.mux.closeCh)
}
