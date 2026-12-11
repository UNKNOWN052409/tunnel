package forward

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	tlstransport "github.com/fabric/fabric-runtime/pkg/runtime/transport/tls"
	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
)

// These tests reproduce FWD-ADV-001 at the destination Write boundary. They do
// not require a TCP peer to acknowledge, read, or commit successfully written data.
// Completion requires both bridge outcomes, beyond flushing the local tunnel.

func completionIntegrityChannels(t *testing.T, ctx context.Context) (tunnel.Channel, tunnel.Channel) {
	t.Helper()
	serverTLS, clientTLS := testCertificates(t)
	serverTransport, err := tlstransport.New(tlstransport.WithConfig(serverTLS))
	if err != nil {
		t.Fatal(err)
	}
	var listener transport.Listener
	observed := &boundTransport{Transport: serverTransport, bound: func(ln transport.Listener) { listener = ln }}
	caps := tunnel.DefaultTunnelCapabilities()
	caps.Keepalive = false
	server := tunnel.NewServerTunnel(observed,
		tunnel.TunnelIdentity{PeerID: "completion-server", Role: "server", Credential: testSecret}, caps,
		tunnel.WithServerAuth(tunnel.NewPSKAuthenticator(testSecret)))
	t.Cleanup(func() { _ = server.Close() })
	if err := server.Listen(ctx, tunnel.TunnelEndpoint{Address: "127.0.0.1:0", Transport: "tls"}); err != nil {
		t.Fatal(err)
	}
	if listener == nil {
		t.Fatal("TLS listener was not bound")
	}
	clientTransport, err := tlstransport.New(tlstransport.WithConfig(clientTLS))
	if err != nil {
		t.Fatal(err)
	}
	client := tunnel.NewClientTunnel(clientTransport,
		tunnel.TunnelIdentity{PeerID: "completion-client", Role: "client", Credential: testSecret}, caps,
		tunnel.WithClientAuth(tunnel.NewPSKAuthenticator(testSecret)))
	t.Cleanup(func() { _ = client.Close() })
	clientSession, err := client.Dial(ctx, tunnel.TunnelEndpoint{Address: listener.Addr().String(), Transport: "tls"})
	if err != nil {
		t.Fatal(err)
	}
	serverSession, err := server.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	clientChannel, err := clientSession.OpenChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	serverChannel, err := serverSession.AcceptChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return clientChannel, serverChannel
}

func completionIntegrityTCPPair(t *testing.T, deadline time.Time) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := ln.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	peer, err := net.DialTimeout("tcp", ln.Addr().String(), time.Until(deadline))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	conn, err := ln.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	for _, c := range []net.Conn{conn, peer} {
		if err := c.SetDeadline(deadline); err != nil {
			t.Fatal(err)
		}
	}
	return conn, peer.(*net.TCPConn)
}

// Only Write is fault-injected. Read, half-close and accepted byte counts use
// the actual loopback TCP connection. Close always interrupts the barrier.
type completionIntegrityUpstream struct {
	*net.TCPConn
	entered, release, closed chan struct{}
	enterOnce, closeOnce     sync.Once
	accepted                 atomic.Int64
	cause                    error
}

func (w *completionIntegrityUpstream) Write(p []byte) (int, error) {
	w.enterOnce.Do(func() { close(w.entered) })
	select {
	case <-w.release:
	case <-w.closed:
		return 0, net.ErrClosed
	}
	if w.cause != nil {
		// The partial count is from a real TCP Write, never a fabricated delivery.
		n, err := w.TCPConn.Write(p[:min(3, len(p))])
		w.accepted.Add(int64(n))
		if err != nil {
			return n, err
		}
		return n, w.cause
	}
	n, err := w.TCPConn.Write(p)
	w.accepted.Add(int64(n))
	return n, err
}

func (w *completionIntegrityUpstream) Close() error {
	w.closeOnce.Do(func() { close(w.closed) })
	return w.TCPConn.Close()
}

type completionIntegrityResult struct {
	stats CopyStats
	err   error
}

func completionIntegrityAwait(t *testing.T, ctx context.Context, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatalf("%s watchdog: %v", what, ctx.Err())
	}
}

func completionIntegrityBridgeResult(t *testing.T, ctx context.Context, done <-chan completionIntegrityResult, what string) completionIntegrityResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		t.Fatalf("%s watchdog: %v", what, ctx.Err())
		return completionIntegrityResult{}
	}
}

func completionIntegrityRun(t *testing.T, failWrite bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	clientChannel, serverChannel := completionIntegrityChannels(t, ctx)
	local, caller := completionIntegrityTCPPair(t, deadline)
	upstreamTCP, origin := completionIntegrityTCPPair(t, deadline)
	sentinel := errors.New("completion-integrity injected upstream write failure")
	upstream := &completionIntegrityUpstream{TCPConn: upstreamTCP,
		entered: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{})}
	if failWrite {
		upstream.cause = sentinel
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(upstream.release) }) }
	defer release()
	defer upstream.Close()
	clientDone := make(chan completionIntegrityResult, 1)
	serverDone := make(chan completionIntegrityResult, 1)
	var bridges sync.WaitGroup
	bridges.Add(2)
	go func() {
		defer bridges.Done()
		stats, err := Bridge(ctx, local, newFramedStream(clientChannel))
		clientDone <- completionIntegrityResult{stats, err}
	}()
	go func() {
		defer bridges.Done()
		stats, err := Bridge(ctx, newFramedStream(serverChannel), upstream)
		serverDone <- completionIntegrityResult{stats, err}
	}()
	defer func() {
		cancel()
		release()
		_ = local.Close()
		_ = caller.Close()
		_ = upstream.Close()
		_ = origin.Close()
		_ = clientChannel.Close()
		_ = serverChannel.Close()
		joined := make(chan struct{})
		go func() { bridges.Wait(); close(joined) }()
		select {
		case <-joined:
		case <-time.After(2 * time.Second):
			t.Error("bridge goroutines did not join during cleanup")
		}
	}()

	// No request is sent until the response EOF has crossed both real bridges.
	response := []byte("response-before-request")
	if err := writeAll(origin, response); err != nil {
		t.Fatal(err)
	}
	if err := origin.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	gotResponse, err := io.ReadAll(io.LimitReader(caller, int64(len(response)+1)))
	if err != nil || !bytes.Equal(gotResponse, response) {
		t.Fatalf("response half-close: bytes=%q err=%v", gotResponse, err)
	}
	// This request plus records is well below the production receive window.
	request := bytes.Repeat([]byte("pending-request-"), 32)
	if err := writeAll(caller, request); err != nil {
		t.Fatal(err)
	}
	if err := caller.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	completionIntegrityAwait(t, ctx, upstream.entered, "upstream Write entry")
	if n := upstream.accepted.Load(); n != 0 {
		t.Fatalf("barrier admitted %d bytes before release", n)
	}

	// Release the actual destination Write before waiting for completion. A fixed
	// bridge must wait for this outcome; a watchdog is not an observation of success.
	release()
	serverResult := completionIntegrityBridgeResult(t, ctx, serverDone, "server result after Write release")
	clientResult := completionIntegrityBridgeResult(t, ctx, clientDone, "client final result")
	if !failWrite {
		gotRequest, readErr := io.ReadAll(io.LimitReader(origin, int64(len(request)+1)))
		if readErr != nil || !bytes.Equal(gotRequest, request) {
			t.Fatalf("successful upstream request: bytes=%d err=%v", len(gotRequest), readErr)
		}
		if clientResult.err != nil || serverResult.err != nil || upstream.accepted.Load() != int64(len(request)) {
			t.Fatalf("successful control: client=%v server=%v accepted=%d", clientResult.err, serverResult.err, upstream.accepted.Load())
		}
		if serverResult.stats.LeftToRight != uint64(len(request)) || serverResult.stats.RightToLeft != uint64(len(response)) {
			t.Fatalf("successful server counts: %+v", serverResult.stats)
		}
	} else {
		if !errors.Is(serverResult.err, sentinel) || serverResult.stats.LeftToRight != 3 || upstream.accepted.Load() != 3 {
			t.Fatalf("late error was not the injected partial TCP Write: server=%v stats=%+v accepted=%d", serverResult.err, serverResult.stats, upstream.accepted.Load())
		}
	}
	if clientResult.stats.LeftToRight != uint64(len(request)) || clientResult.stats.RightToLeft != uint64(len(response)) {
		t.Fatalf("client counts: %+v", clientResult.stats)
	}
	if ctx.Err() != nil {
		t.Fatalf("parent expired before the observation completed: %v", ctx.Err())
	}
	if failWrite && clientResult.err == nil {
		t.Fatalf("FWD-ADV-001: client Bridge returned nil although upstream accepted only 3/%d bytes and failed: %v", len(request), serverResult.err)
	}
}

func TestBridgeResponseEOFCannotHideLateUpstreamWriteFailure(t *testing.T) {
	completionIntegrityRun(t, true)
}

func TestBridgeResponseEOFAllowsSuccessfulPendingUpstreamWrite(t *testing.T) {
	completionIntegrityRun(t, false)
}

// A serial companion isolates the second guard: a late non-nil failure must
// produce an error record or a channel reset, rather than another clean EOF.
type completionIntegrityWire struct {
	wireFixture
	closes int
}

func (w *completionIntegrityWire) Close() error { w.closes++; return nil }

func TestFramedStreamLateErrorAfterResponseHalfClose(t *testing.T) {
	wire := &completionIntegrityWire{}
	stream := newFramedStream(wire)
	if err := stream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	before := append([]byte(nil), wire.output.Bytes()...)
	if !bytes.Equal(before, recordBytes(eofRecord, 0, nil)) || wire.halfCloses != 0 || wire.flushes != 1 {
		t.Fatalf("initial directional EOF: wire=%x half-closes=%d flushes=%d", before, wire.halfCloses, wire.flushes)
	}
	receiver := newFramedStream(&wireFixture{reader: bytes.NewReader(before)})
	if _, err := io.ReadAll(receiver); err != nil {
		t.Fatalf("initial response EOF: %v", err)
	}
	lateErr := stream.CloseWithError(errors.New("completion-integrity late failure"))
	after := wire.output.Bytes()
	errorSignaled := len(after) >= len(before)+5 && bytes.Equal(after[len(before):], recordBytes(errorRecord, 0, nil)) && wire.flushes > 1
	if !errorSignaled && wire.closes == 0 {
		t.Fatalf("FWD-ADV-001: CloseWithError after response EOF emitted no failure record or reset: err=%v wire=%x flushes=%d", lateErr, after, wire.flushes)
	}
}

func TestCompletionRequiresFinalPeerOutcome(t *testing.T) {
	eof := recordBytes(eofRecord, 0, nil)
	cases := []struct {
		name string
		tail []byte
		want error
	}{
		{"missing", nil, io.ErrUnexpectedEOF},
		{"partial-header", []byte{completeRecord}, io.ErrUnexpectedEOF},
		{"late-error", recordBytes(errorRecord, 0, nil), ErrRemoteStream},
		{"nonzero-completion", recordBytes(completeRecord, 1, nil), ErrStreamProtocol},
		{"data-after-eof", recordBytes(dataRecord, 1, []byte("x")), ErrStreamProtocol},
		{"duplicate-eof", recordBytes(eofRecord, 0, nil), ErrStreamProtocol},
		{"trailing-byte", append(recordBytes(completeRecord, 0, nil), 99), ErrStreamProtocol},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wire := append(append([]byte(nil), eof...), tc.tail...)
			stream := newFramedStream(&wireFixture{reader: bytes.NewReader(wire)})
			if _, err := io.ReadAll(stream); err != nil {
				t.Fatal(err)
			}
			if err := stream.awaitCompletion(); !errors.Is(err, tc.want) {
				t.Fatalf("completion returned %v, want %v", err, tc.want)
			}
		})
	}
}

func TestCompletionSeparatesDirectionalEOFAndFinalFIN(t *testing.T) {
	peer := append(recordBytes(eofRecord, 0, nil), recordBytes(completeRecord, 0, nil)...)
	wire := &wireFixture{reader: bytes.NewReader(peer), maxWrite: 2}
	stream := newFramedStream(wire)
	if err := stream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if wire.halfCloses != 0 || wire.flushes != 1 {
		t.Fatalf("directional EOF closed final outcome: %+v", wire)
	}
	if _, err := io.ReadAll(stream); err != nil {
		t.Fatal(err)
	}
	if err := stream.sendCompletion(); err != nil {
		t.Fatal(err)
	}
	if err := stream.awaitCompletion(); err != nil {
		t.Fatal(err)
	}
	if wire.halfCloses != 1 || wire.flushes != 2 {
		t.Fatalf("completion half-closes=%d flushes=%d", wire.halfCloses, wire.flushes)
	}
	if !bytes.Equal(wire.output.Bytes(), peer) {
		t.Fatalf("completion wire=%x", wire.output.Bytes())
	}
	if _, err := stream.Write([]byte("late")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("late write: %v", err)
	}
}

func TestStatusRejectsLegacyCompletionProtocol(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	legacy := &wireFixture{reader: bytes.NewReader([]byte{'F', 'F', 'W', '1', 0})}
	if err := receiveStatus(ctx, legacy, time.Second); err == nil {
		t.Fatal("accepted peer without final completion contract")
	}
	wire := &wireFixture{}
	if err := sendStatus(ctx, wire, time.Second, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(wire.output.Bytes(), []byte{'F', 'F', 'W', '2', 0}) {
		t.Fatalf("status version=%x", wire.output.Bytes())
	}
}

func TestCompletionWaitHonorsCallerCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	clientChannel, peerChannel := completionIntegrityChannels(t, ctx)
	local, caller := completionIntegrityTCPPair(t, deadline)
	defer clientChannel.Close()
	defer peerChannel.Close()
	done := make(chan completionIntegrityResult, 1)
	go func() {
		stats, err := Bridge(ctx, local, newFramedStream(clientChannel))
		done <- completionIntegrityResult{stats, err}
	}()
	peer := newFramedStream(peerChannel)
	if err := peer.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := caller.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(caller); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(peer); err != nil {
		t.Fatal(err)
	}
	var header [5]byte
	if _, err := io.ReadFull(peerChannel, header[:]); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(header[:], recordBytes(completeRecord, 0, nil)) {
		t.Fatalf("missing local completion: %x", header)
	}
	cancel()
	watchdog, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	result := completionIntegrityBridgeResult(t, watchdog, done, "cancelled completion wait")
	if !errors.Is(result.err, context.Canceled) {
		t.Fatalf("completion cancellation: %v", result.err)
	}
}

func TestLateRemoteErrorInterruptsIdleUpload(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	clientChannel, peerChannel := completionIntegrityChannels(t, ctx)
	local, caller := completionIntegrityTCPPair(t, deadline)
	defer clientChannel.Close()
	defer peerChannel.Close()
	done := make(chan completionIntegrityResult, 1)
	go func() {
		stats, err := Bridge(ctx, local, newFramedStream(clientChannel))
		done <- completionIntegrityResult{stats, err}
	}()
	peer := newFramedStream(peerChannel)
	if err := peer.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	// The caller observes response EOF but keeps its upload direction idle/open.
	if _, err := io.ReadAll(caller); err != nil {
		t.Fatal(err)
	}
	if err := peer.CloseWithError(errors.New("late upstream failure")); err != nil {
		t.Fatal(err)
	}
	result := completionIntegrityBridgeResult(t, ctx, done, "late error with idle upload")
	if !errors.Is(result.err, ErrRemoteStream) {
		t.Fatalf("late failure was delayed or lost: %v", result.err)
	}
	if ctx.Err() != nil {
		t.Fatalf("late failure waited for deadline: %v", ctx.Err())
	}
}

func TestCompletedStreamCloseDoesNotResetPeer(t *testing.T) {
	wire := &completionIntegrityWire{}
	stream := newFramedStream(wire)
	stream.finishCompletion()
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	if wire.closes != 0 {
		t.Fatal("completed stream cleanup reset peer")
	}
}

// This unbuffered byte-stream fixture is stricter than a sub-record receive
// window: every write waits for the peer to read. It is not a network benchmark.
type completionRendezvousChannel struct {
	tunnel.Channel
	reader *io.PipeReader
	writer *io.PipeWriter
	once   sync.Once
	resets atomic.Int64
}

func (c *completionRendezvousChannel) Read(p []byte) (int, error)       { return c.reader.Read(p) }
func (c *completionRendezvousChannel) Write(p []byte) (int, error)      { return c.writer.Write(p) }
func (c *completionRendezvousChannel) CloseWrite() error                { return c.writer.Close() }
func (c *completionRendezvousChannel) Flush() error                     { return nil }
func (c *completionRendezvousChannel) SetReadDeadline(time.Time) error  { return nil }
func (c *completionRendezvousChannel) SetWriteDeadline(time.Time) error { return nil }
func (c *completionRendezvousChannel) Close() error {
	c.once.Do(func() { c.resets.Add(1); _ = c.reader.Close(); _ = c.writer.CloseWithError(net.ErrClosed) })
	return nil
}

func TestCompletionWithUnbufferedPeerDoesNotDeadlockOrReset(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	deadline, _ := ctx.Deadline()
	ar, bw := io.Pipe()
	br, aw := io.Pipe()
	a := &completionRendezvousChannel{reader: ar, writer: aw}
	b := &completionRendezvousChannel{reader: br, writer: bw}
	defer a.Close()
	defer b.Close()
	left, leftPeer := completionIntegrityTCPPair(t, deadline)
	right, rightPeer := completionIntegrityTCPPair(t, deadline)
	if err := leftPeer.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := rightPeer.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	done := make(chan completionIntegrityResult, 2)
	go func() {
		stats, err := Bridge(ctx, left, newFramedStream(a))
		done <- completionIntegrityResult{stats, err}
	}()
	go func() {
		stats, err := Bridge(ctx, newFramedStream(b), right)
		done <- completionIntegrityResult{stats, err}
	}()
	for i := 0; i < 2; i++ {
		result := completionIntegrityBridgeResult(t, ctx, done, "unbuffered completion")
		if result.err != nil {
			t.Fatalf("unbuffered completion: %v", result.err)
		}
	}
	if a.resets.Load() != 0 || b.resets.Load() != 0 {
		t.Fatalf("successful peer reset: %d/%d", a.resets.Load(), b.resets.Load())
	}
}
