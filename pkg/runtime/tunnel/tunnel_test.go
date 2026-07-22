package tunnel

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

// pipeConn wraps net.Pipe connections to implement tunnel.Conn and track addresses.
type pipeConn struct {
	net.Conn
}

func newPipeConn() (*pipeConn, *pipeConn) {
	a, b := net.Pipe()
	return &pipeConn{Conn: a}, &pipeConn{Conn: b}
}

func (p *pipeConn) Flush() error { return nil }

// TestLifecycleTransitions tests valid state transitions.
func TestLifecycleTransitions(t *testing.T) {
	lc := NewLifecycle()

	states := []TunnelState{
		TunnelStateInitializing,
		TunnelStateAuthenticating,
		TunnelStateNegotiating,
		TunnelStateActive,
		TunnelStateClosing,
		TunnelStateClosed,
		TunnelStateCleanedUp,
	}

	for _, s := range states {
		if err := lc.Transition(s); err != nil {
			t.Fatalf("Transition to %s failed: %v", s, err)
		}
	}

	if lc.State() != TunnelStateCleanedUp {
		t.Errorf("Expected CleanedUp state, got %s", lc.State())
	}
}

// TestLifecycleInvalidTransition tests that invalid transitions are rejected.
func TestLifecycleInvalidTransition(t *testing.T) {
	lc := NewLifecycle()
	err := lc.Transition(TunnelStateActive) // skip initializing
	if err == nil {
		t.Error("Expected error for invalid transition New → Active")
	}
}

// TestSessionManagerCreateClose tests basic session creation and closing.
func TestSessionManagerCreateClose(t *testing.T) {
	sm := NewSessionManager()
	tid := TunnelID("test-tunnel-1")

	sid, err := sm.CreateSession(tid, "peer1")
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	if string(sid) == "" {
		t.Error("Session ID should not be empty")
	}
	if len(string(sid)) < 20 {
		t.Errorf("Session ID too short: %q", string(sid))
	}

	if err := sm.CloseSession(sid); err != nil {
		t.Fatalf("CloseSession failed: %v", err)
	}

	if _, ok := sm.GetSession(sid); ok {
		t.Error("Session should not exist after close")
	}
}

// TestSessionManagerLimits tests max sessions and channels.
func TestSessionManagerLimits(t *testing.T) {
	sm := NewSessionManager()
	tid := TunnelID("test-tunnel-2")

	// Create max sessions
	for i := 0; i < maxSessionsPerTunnel; i++ {
		_, err := sm.CreateSession(tid, "peer1")
		if err != nil {
			t.Fatalf("Failed to create session %d: %v", i, err)
		}
	}

	// Next session should fail
	_, err := sm.CreateSession(tid, "peer1")
	if err == nil {
		t.Error("Expected error for exceeding session limit")
	}
}

// TestChannelMultiplexing tests basic channel open/close over a pipe.
func TestChannelMultiplexing(t *testing.T) {
	a, b := newPipeConn()

	muxA := newMultiplexer(a)
	muxB := newMultiplexer(b)

	muxA.Start()
	muxB.Start()

	ctx := context.Background()

	// Open channel from A
	chA, err := muxA.OpenChannel(ctx)
	if err != nil {
		t.Fatalf("OpenChannel failed: %v", err)
	}

	// Accept channel on B
	chB, err := muxB.AcceptChannel(ctx)
	if err != nil {
		t.Fatalf("AcceptChannel failed: %v", err)
	}

	// Send from A
	msg := []byte("hello channel")
	if _, err := chA.Write(msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	// Receive on B
	buf := make([]byte, 1024)
	n, err := chB.Read(buf)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	if string(buf[:n]) != string(msg) {
		t.Errorf("Expected %q, got %q", string(msg), string(buf[:n]))
	}

	// Close and verify EOF
	chA.Close()
	_, err = chB.Read(buf)
	if err == nil {
		t.Error("Expected EOF on closed channel")
	}

	muxA.Close()
	muxB.Close()
}

// TestChannelMultiple tests multiple concurrent channels.
func TestChannelMultiple(t *testing.T) {
	a, b := newPipeConn()

	muxA := newMultiplexer(a)
	muxB := newMultiplexer(b)

	muxA.Start()
	muxB.Start()

	ctx := context.Background()

	// Open 3 channels
	var chsA []*channel
	for i := 0; i < 3; i++ {
		ch, err := muxA.OpenChannel(ctx)
		if err != nil {
			t.Fatalf("OpenChannel %d failed: %v", i, err)
		}
		chsA = append(chsA, ch)
	}

	// Accept all on B
	for i := 0; i < 3; i++ {
		ch, err := muxB.AcceptChannel(ctx)
		if err != nil {
			t.Fatalf("AcceptChannel %d failed: %v", i, err)
		}

		// Echo back
		go func(c *channel) {
			buf := make([]byte, 1024)
			n, err := c.Read(buf)
			if err == nil {
				c.Write(buf[:n])
			}
		}(ch)
	}

	// Send on each channel
	for i, ch := range chsA {
		msg := []byte{byte('A' + i)}
		if _, err := ch.Write(msg); err != nil {
			t.Fatalf("Write on ch %d failed: %v", i, err)
		}

		buf := make([]byte, 1)
		if _, err := ch.Read(buf); err != nil {
			t.Fatalf("Read on ch %d failed: %v", i, err)
		}
		if buf[0] != msg[0] {
			t.Errorf("Ch %d: expected %c, got %c", i, msg[0], buf[0])
		}
	}

	muxA.Close()
	muxB.Close()
}

// TestSessionIDGeneration tests that session IDs are unique and properly formatted.
func TestSessionIDGeneration(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 100; i++ {
		id, err := generateSessionID()
		if err != nil {
			t.Fatalf("generateSessionID failed: %v", err)
		}
		if len(string(id)) < 20 {
			t.Errorf("Session ID too short: %s", string(id))
		}
		if seen[string(id)] {
			t.Errorf("Duplicate session ID: %s", string(id))
		}
		seen[string(id)] = true
	}
}

// TestLifecycleTimeout tests that state timeouts are enforced.
func TestLifecycleTimeout(t *testing.T) {
	lc := NewLifecycle(
		WithStateTimeout(TunnelStateInitializing, 10*time.Millisecond),
	)

	lc.Transition(TunnelStateInitializing)

	err := lc.RunWithTimeout(func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	if err == nil {
		t.Error("Expected timeout error")
	}
}

// TestReliableConnKeepalive tests basic keepalive functionality.
func TestReliableConnKeepalive(t *testing.T) {
	a, _ := newPipeConn()

	rc := NewReliableConn(a,
		WithKeepalive(10*time.Millisecond, 5*time.Millisecond, 3),
	)
	rc.Start()

	// Should be healthy initially
	if !rc.IsHealthy() {
		t.Error("Expected healthy connection")
	}

	rc.Close()
}

// TestNonceTracker tests replay protection.
func TestNonceTracker(t *testing.T) {
	nt := NewNonceTracker(10)

	nonce1, _ := GenerateNonce()
	nonce2, _ := GenerateNonce()

	if nt.IsSeen(nonce1) {
		t.Error("First nonce should not be seen")
	}
	if !nt.IsSeen(nonce1) {
		t.Error("Second check of same nonce should be seen (replay)")
	}
	if nt.IsSeen(nonce2) {
		t.Error("Different nonce should not be seen")
	}
}

// TestAuthenticatorPSK tests PSK-based authentication.
func TestAuthenticatorPSK(t *testing.T) {
	auth := NewPSKAuthenticator("shared-secret")

	validID := TunnelIdentity{
		PeerID:     "peer1",
		Credential: "shared-secret",
	}

	invalidID := TunnelIdentity{
		PeerID:     "peer2",
		Credential: "wrong-secret",
	}

	peerID, err := auth.Authenticate(context.Background(), validID)
	if err != nil {
		t.Fatalf("Valid auth failed: %v", err)
	}
	if peerID != "peer1" {
		t.Errorf("Expected peer1, got %s", peerID)
	}

	_, err = auth.Authenticate(context.Background(), invalidID)
	if err == nil {
		t.Error("Invalid auth should have failed")
	}
}

// TestTunnelRegistry tests the registry.
func TestTunnelRegistry(t *testing.T) {
	reg := NewRegistry()

	info := TunnelInfo{
		Name:      "test-tunnel",
		Version:   "1.0.0",
		TunnelType: "test",
	}

	// Can't register nil tunnel in this test, so just test registration with non-nil
	dummy := &dummyTunnel{}
	if err := reg.Register(dummy, info); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// Duplicate
	if err := reg.Register(dummy, info); err == nil {
		t.Error("Expected error on duplicate registration")
	}

	// Lookup
	if _, ok := reg.Lookup("test-tunnel"); !ok {
		t.Error("Lookup failed")
	}

	// List
	if len(reg.List()) != 1 {
		t.Errorf("Expected 1 tunnel, got %d", len(reg.List()))
	}

	// Unregister
	if err := reg.Unregister("test-tunnel"); err != nil {
		t.Fatalf("Unregister failed: %v", err)
	}
	if _, ok := reg.Lookup("test-tunnel"); ok {
		t.Error("Should not exist after unregister")
	}
}

// TestTunnelManager tests the manager.
func TestTunnelManager(t *testing.T) {
	reg := NewRegistry()
	mgr := NewManager(reg)

	dummy := &dummyTunnel{}
	info := TunnelInfo{
		Name:      "test-tunnel",
		Version:   "1.0.0",
		TunnelType: "test",
	}

	if err := mgr.Register(dummy, info); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	health := mgr.Health(context.Background())
	if _, ok := health["test-tunnel"]; !ok {
		t.Error("Expected health for test-tunnel")
	}

	mgr.Shutdown()
}

// dummyTunnel implements Tunnel for testing.
type dummyTunnel struct{}

func (d *dummyTunnel) Dial(ctx context.Context, ep TunnelEndpoint) (Session, error) {
	return nil, nil
}
func (d *dummyTunnel) Listen(ctx context.Context, ep TunnelEndpoint) error { return nil }
func (d *dummyTunnel) Accept(ctx context.Context) (Session, error)         { return nil, nil }
func (d *dummyTunnel) Close() error                                        { return nil }
func (d *dummyTunnel) Info() TunnelInfo {
	return TunnelInfo{Name: "dummy", Version: "1.0.0", State: TunnelStateNew}
}
func (d *dummyTunnel) Capabilities() TunnelCapabilities { return TunnelCapabilities{MaxChannels: 64} }
func (d *dummyTunnel) Health(ctx context.Context) TunnelHealth { return TunnelHealth{Alive: true} }

// TestChannelFlowControl tests basic flow control behavior.
func TestChannelFlowControl(t *testing.T) {
	a, b := newPipeConn()

	muxA := newMultiplexer(a)
	muxB := newMultiplexer(b)

	muxA.Start()
	muxB.Start()

	ctx := context.Background()

	chA, err := muxA.OpenChannel(ctx)
	if err != nil {
		t.Fatalf("OpenChannel failed: %v", err)
	}

	chB, err := muxB.AcceptChannel(ctx)
	if err != nil {
		t.Fatalf("AcceptChannel failed: %v", err)
	}

	// Write small message (well within send window)
	msg := []byte("flow control test")
	if _, err := chA.Write(msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	// Read on B
	buf := make([]byte, 1024)
	n, err := chB.Read(buf)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if string(buf[:n]) != string(msg) {
		t.Errorf("Expected %q, got %q", string(msg), string(buf[:n]))
	}

	muxA.Close()
	muxB.Close()
}

// TestSessionCreateAccept tests session creation on client and accept on server.
func TestSessionCreateAccept(t *testing.T) {
	sm := NewSessionManager()
	tid := TunnelID("test-tunnel-3")

	sid, err := sm.CreateSession(tid, "peer-test")
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	sm.UpdateSessionState(sid, SessionStateOpen)
	sm.UpdateSessionState(sid, SessionStateActive)

	info := sm.ListSessions(tid)
	if len(info) != 1 {
		t.Errorf("Expected 1 session, got %d", len(info))
	}

	count := sm.SessionCount()
	if count != 1 {
		t.Errorf("Expected 1 session count, got %d", count)
	}

	sm.CloseSession(sid)
	if sm.SessionCount() != 0 {
		t.Errorf("Expected 0 sessions after close, got %d", sm.SessionCount())
	}
}

// TestTunnelInfoString tests state string representations.
func TestTunnelInfoString(t *testing.T) {
	cases := []struct {
		state    TunnelState
		expected string
	}{
		{TunnelStateNew, "new"},
		{TunnelStateActive, "active"},
		{TunnelStateClosing, "closing"},
		{TunnelStateClosed, "closed"},
		{TunnelState(11), "unknown"},
	}

	for _, c := range cases {
		if got := c.state.String(); got != c.expected {
			t.Errorf("TunnelState(%d).String() = %q, want %q", c.state, got, c.expected)
		}
	}
}

// TestClientServerHandshake tests end-to-end client/server tunnel with real auth and negotiation.
func TestClientServerHandshake(t *testing.T) {
	a, b := newPipeConn()

	secret := "test-secret"

	// Create server with auth
	serverID := TunnelIdentity{PeerID: "server", Credential: secret}
	server := NewServerTunnel(nil, serverID, DefaultTunnelCapabilities(),
		WithServerAuth(NewPSKAuthenticator(secret)))
	server.caps = DefaultTunnelCapabilities()

	// Create client with auth
	clientID := TunnelIdentity{PeerID: "client", Credential: secret}
	client := NewClientTunnel(nil, clientID, DefaultTunnelCapabilities(),
		WithClientAuth(NewPSKAuthenticator(secret)))
	client.caps = DefaultTunnelCapabilities()

	// Transport is nil because we directly inject the pipe connection.
	// The test manually drives auth+negotiation over the pipe.

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Run client auth+negotiation on one goroutine
	errCh := make(chan error, 2)
	go func() {
		raw := &transportConnWrapper{Conn: a}
		err := client.performAuthHandshake(ctx, raw, clientID)
		if err != nil {
			errCh <- err
			return
		}
		_, err = client.performNegotiation(ctx, raw)
		errCh <- err
	}()

	// Run server auth+negotiation
	go func() {
		raw := &transportConnWrapper{Conn: b}
		_, err := server.performServerAuth(ctx, raw)
		if err != nil {
			errCh <- err
			return
		}
		_, err = server.performServerNegotiation(ctx, raw)
		errCh <- err
	}()

	// Wait for both to complete
	for i := 0; i < 2; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("Handshake failed: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("Handshake timed out")
		}
	}

	a.Close()
	b.Close()
}

// TestClientServerHandshakeFailure tests that auth failure is properly rejected.
func TestClientServerHandshakeFailure(t *testing.T) {
	a, b := newPipeConn()

	secret := "correct-secret"
	wrongSecret := "wrong-secret"

	serverID := TunnelIdentity{PeerID: "server", Credential: secret}
	server := NewServerTunnel(nil, serverID, DefaultTunnelCapabilities(),
		WithServerAuth(NewPSKAuthenticator(secret)))
	server.caps = DefaultTunnelCapabilities()

	clientID := TunnelIdentity{PeerID: "client", Credential: wrongSecret}
	client := NewClientTunnel(nil, clientID, DefaultTunnelCapabilities(),
		WithClientAuth(NewPSKAuthenticator(secret)))
	client.caps = DefaultTunnelCapabilities()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	errCh := make(chan error, 2)
	go func() {
		raw := &transportConnWrapper{Conn: a}
		err := client.performAuthHandshake(ctx, raw, clientID)
		errCh <- err
	}()

	go func() {
		raw := &transportConnWrapper{Conn: b}
		_, err := server.performServerAuth(ctx, raw)
		errCh <- err
	}()

	// Wait for results
	var results []error
	for i := 0; i < 2; i++ {
		select {
		case err := <-errCh:
			results = append(results, err)
		case <-ctx.Done():
			t.Fatal("Handshake timed out")
		}
	}

	// At least one side should fail
	failed := false
	for _, err := range results {
		if err != nil {
			failed = true
			break
		}
	}
	if !failed {
		t.Error("Expected authentication failure, but both sides succeeded")
	}

	a.Close()
	b.Close()
}

var _ = sync.Mutex{} // ensure sync import used
