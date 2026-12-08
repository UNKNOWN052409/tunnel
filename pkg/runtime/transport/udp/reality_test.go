package udp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

const udpRealityTimeout = 3 * time.Second

type udpRealityIOResult struct {
	n    int
	data string
	err  error
}

type udpRealityObservedContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *udpRealityObservedContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func udpRealityListen(t *testing.T, tr *Transport) *listener {
	t.Helper()
	conn, err := tr.Listen(context.Background(), "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	l, ok := conn.(*listener)
	if !ok {
		conn.Close()
		t.Fatalf("Listen returned %T", conn)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func udpRealityDial(t *testing.T, tr *Transport, l *listener) transport.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), udpRealityTimeout)
	defer cancel()
	c, err := tr.Dial(ctx, l.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.SetWriteDeadline(time.Now().Add(udpRealityTimeout)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	return c
}

func udpRealityAccept(t *testing.T, l *listener) *acceptedConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), udpRealityTimeout)
	defer cancel()
	c, err := l.Accept(ctx)
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	peer, ok := c.(*acceptedConn)
	if !ok {
		c.Close()
		t.Fatalf("Accept returned %T", c)
	}
	t.Cleanup(func() { peer.Close() })
	return peer
}

func udpRealityWrite(t *testing.T, c transport.Conn, packet string) {
	t.Helper()
	n, err := c.Write([]byte(packet))
	if err != nil || n != len(packet) {
		t.Fatalf("Write(%q) = %d, %v", packet, n, err)
	}
}

func udpRealityStartRead(c transport.Conn, size int) <-chan udpRealityIOResult {
	result := make(chan udpRealityIOResult, 1)
	go func() {
		buf := make([]byte, size)
		n, err := c.Read(buf)
		result <- udpRealityIOResult{n: n, data: string(buf[:n]), err: err}
	}()
	return result
}

func udpRealityAwaitIO(t *testing.T, result <-chan udpRealityIOResult) udpRealityIOResult {
	t.Helper()
	select {
	case got := <-result:
		return got
	case <-time.After(udpRealityTimeout):
		t.Fatal("UDP operation did not finish before the test deadline")
		return udpRealityIOResult{}
	}
}

func udpRealityRead(t *testing.T, c transport.Conn, packet string) {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(udpRealityTimeout)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	got := udpRealityAwaitIO(t, udpRealityStartRead(c, 128))
	if got.err != nil || got.n != len(packet) || got.data != packet {
		t.Fatalf("Read = (%d, %q, %v), want (%d, %q, nil)", got.n, got.data, got.err, len(packet), packet)
	}
}

func udpRealityTimeoutError(t *testing.T, result udpRealityIOResult) {
	t.Helper()
	var netErr net.Error
	if result.n != 0 || !errors.Is(result.err, os.ErrDeadlineExceeded) ||
		!errors.As(result.err, &netErr) || !netErr.Timeout() {
		t.Fatalf("operation = (%d, %v), want a net.Error wrapping os.ErrDeadlineExceeded", result.n, result.err)
	}
}

func udpRealityWaitPending(t *testing.T, l *listener, count int) {
	t.Helper()
	timer := time.NewTimer(udpRealityTimeout)
	defer timer.Stop()
	for {
		l.mu.Lock()
		ready := len(l.pending) >= count
		changed := l.acceptChanged
		closed := l.closeErr
		l.mu.Unlock()
		if ready {
			return
		}
		if closed != nil {
			t.Fatalf("listener closed before its peers were queued: %v", closed)
		}
		select {
		case <-changed:
		case <-timer.C:
			t.Fatal("receiver did not queue the expected peer")
		}
	}
}

func udpRealityWaitQueued(t *testing.T, c *acceptedConn, count int) {
	t.Helper()
	timer := time.NewTimer(udpRealityTimeout)
	defer timer.Stop()
	for {
		c.mu.Lock()
		ready := c.queued >= count
		changed := c.readChanged
		c.mu.Unlock()
		if ready {
			return
		}
		select {
		case <-changed:
		case <-c.done:
			t.Fatal("peer closed before its datagrams were queued")
		case <-timer.C:
			t.Fatal("receiver did not queue the expected datagram")
		}
	}
}

func udpRealityPeers(t *testing.T, tr *Transport) (*listener, transport.Conn, transport.Conn, *acceptedConn, *acceptedConn) {
	t.Helper()
	l := udpRealityListen(t, tr)
	a := udpRealityDial(t, tr, l)
	b := udpRealityDial(t, tr, l)
	udpRealityWrite(t, a, "hello-a")
	udpRealityWrite(t, b, "hello-b")
	first, second := udpRealityAccept(t, l), udpRealityAccept(t, l)
	byRemote := map[string]*acceptedConn{first.RemoteAddr().String(): first, second.RemoteAddr().String(): second}
	peerA, peerB := byRemote[a.LocalAddr().String()], byRemote[b.LocalAddr().String()]
	if peerA == nil || peerB == nil || peerA == peerB {
		t.Fatalf("accepted remotes = %v, want distinct client addresses %s and %s", byRemote, a.LocalAddr(), b.LocalAddr())
	}
	udpRealityRead(t, peerA, "hello-a")
	udpRealityRead(t, peerB, "hello-b")
	return l, a, b, peerA, peerB
}

func TestRealityPeerInterleavingAndReplySources(t *testing.T) {
	l, a, b, peerA, peerB := udpRealityPeers(t, New(WithReadTimeout(udpRealityTimeout)))
	for _, peer := range []*acceptedConn{peerA, peerB} {
		if peer.LocalAddr().String() != l.Addr().String() {
			t.Fatalf("peer local address = %s, listener = %s", peer.LocalAddr(), l.Addr())
		}
	}
	for round := 0; round < 3; round++ {
		b1, a1 := fmt.Sprintf("b%d-1", round), fmt.Sprintf("a%d-1", round)
		b2, a2 := fmt.Sprintf("b%d-2", round), fmt.Sprintf("a%d-2", round)
		udpRealityWrite(t, b, b1)
		udpRealityWrite(t, a, a1)
		udpRealityWrite(t, b, b2)
		udpRealityWrite(t, a, a2)
		udpRealityRead(t, peerA, a1)
		udpRealityRead(t, peerA, a2)
		udpRealityRead(t, peerB, b1)
		udpRealityRead(t, peerB, b2)
	}
	udpRealityWrite(t, peerA, "reply-a")
	udpRealityWrite(t, peerB, "reply-b")
	// Connected clients only receive replies from the original listener address.
	udpRealityRead(t, a, "reply-a")
	udpRealityRead(t, b, "reply-b")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if c, err := l.Accept(ctx); c != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("repeated source created another peer: conn=%v, err=%v", c, err)
	}
}

func TestRealityZeroLengthAndTruncatedDatagrams(t *testing.T) {
	tr := New(WithReadTimeout(udpRealityTimeout))
	l := udpRealityListen(t, tr)
	client := udpRealityDial(t, tr, l)
	udpRealityWrite(t, client, "")
	peer := udpRealityAccept(t, l)
	udpRealityRead(t, peer, "")
	udpRealityWrite(t, client, "")
	udpRealityWrite(t, client, "tail")
	udpRealityRead(t, peer, "")
	udpRealityRead(t, peer, "tail")
	udpRealityWrite(t, peer, "")
	udpRealityRead(t, client, "")
	udpRealityWrite(t, client, "abcdef")
	udpRealityWrite(t, client, "next")
	got := udpRealityAwaitIO(t, udpRealityStartRead(peer, 2))
	if got.err != nil || got.n != 2 || got.data != "ab" {
		t.Fatalf("short Read = %+v, want one truncated datagram", got)
	}
	udpRealityRead(t, peer, "next")
	udpRealityWrite(t, client, "discard")
	udpRealityWrite(t, client, "after")
	got = udpRealityAwaitIO(t, udpRealityStartRead(peer, 0))
	if got.err != nil || got.n != 0 {
		t.Fatalf("zero-buffer Read = %+v", got)
	}
	udpRealityRead(t, peer, "after")
}

func TestRealityAcceptCancellationPreservesPeer(t *testing.T) {
	tr := New(WithReadTimeout(udpRealityTimeout))
	l := udpRealityListen(t, tr)
	client := udpRealityDial(t, tr, l)
	udpRealityWrite(t, client, "pending")
	udpRealityWaitPending(t, l, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if c, err := l.Accept(ctx); c != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Accept = (%v, %v)", c, err)
	}
	peer := udpRealityAccept(t, l)
	udpRealityRead(t, peer, "pending")
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	waitCtx := &udpRealityObservedContext{Context: ctx, waiting: make(chan struct{})}
	result := make(chan error, 1)
	go func() {
		c, err := l.Accept(waitCtx)
		if c != nil {
			c.Close()
			err = fmt.Errorf("canceled Accept returned a connection")
		}
		result <- err
	}()
	select {
	case <-waitCtx.waiting:
	case <-time.After(udpRealityTimeout):
		t.Fatal("waiting Accept did not observe its context")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("waiting Accept: %v", err)
		}
	case <-time.After(udpRealityTimeout):
		t.Fatal("canceling Accept did not unblock it")
	}
	udpRealityWrite(t, client, "still-live")
	udpRealityRead(t, peer, "still-live")
	second := udpRealityDial(t, tr, l)
	udpRealityWrite(t, second, "new-peer")
	udpRealityRead(t, udpRealityAccept(t, l), "new-peer")
}

func TestRealityEstablishmentContexts(t *testing.T) {
	tr := New(WithReadTimeout(udpRealityTimeout))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if c, err := tr.Dial(ctx, "invalid endpoint"); c != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("Dial with a canceled context = (%v, %v)", c, err)
	}
	if l, err := tr.Listen(ctx, "invalid address"); l != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("Listen with a canceled context = (%v, %v)", l, err)
	}
	expired, expireCancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer expireCancel()
	if c, err := tr.Dial(expired, "127.0.0.1:9"); c != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Dial with an expired context = (%v, %v)", c, err)
	}
	if l, err := tr.Listen(expired, "127.0.0.1:0"); l != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Listen with an expired context = (%v, %v)", l, err)
	}
	listenCtx, listenCancel := context.WithCancel(context.Background())
	defer listenCancel()
	accepted, err := tr.Listen(listenCtx, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l := accepted.(*listener)
	t.Cleanup(func() { l.Close() })
	listenCancel()
	dialCtx, dialCancel := context.WithCancel(context.Background())
	defer dialCancel()
	client, err := tr.Dial(dialCtx, l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { client.Close() })
	dialCancel()
	udpRealityWrite(t, client, "survives-establishment-contexts")
	peer := udpRealityAccept(t, l)
	udpRealityRead(t, peer, "survives-establishment-contexts")
	udpRealityWrite(t, peer, "reply")
	udpRealityRead(t, client, "reply")
}

func TestRealityPeerCloseReuseAndListenerClose(t *testing.T) {
	tr := New(WithReadTimeout(udpRealityTimeout))
	l, a, b, peerA, peerB := udpRealityPeers(t, tr)
	udpRealityWrite(t, a, "stale")
	udpRealityWaitQueued(t, peerA, 1)
	if err := peerA.Close(); err != nil {
		t.Fatal(err)
	}
	got := udpRealityAwaitIO(t, udpRealityStartRead(peerA, 128))
	if got.n != 0 || !errors.Is(got.err, net.ErrClosed) {
		t.Fatalf("closed peer Read = %+v", got)
	}
	if n, err := peerA.Write([]byte("closed")); n != 0 || !errors.Is(err, net.ErrClosed) {
		t.Fatalf("closed peer Write = (%d, %v)", n, err)
	}
	for name, err := range map[string]error{
		"read deadline":  peerA.SetReadDeadline(time.Time{}),
		"write deadline": peerA.SetWriteDeadline(time.Time{}),
		"flush":          peerA.Flush(),
		"second close":   peerA.Close(),
	} {
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("closed peer %s = %v", name, err)
		}
	}
	udpRealityWrite(t, b, "unaffected")
	udpRealityRead(t, peerB, "unaffected")
	udpRealityWrite(t, a, "fresh")
	fresh := udpRealityAccept(t, l)
	if fresh == peerA || fresh.RemoteAddr().String() != a.LocalAddr().String() {
		t.Fatal("closed source did not obtain a fresh peer")
	}
	udpRealityRead(t, fresh, "fresh")
	blocked := udpRealityStartRead(fresh, 128)
	if err := fresh.Close(); err != nil {
		t.Fatal(err)
	}
	got = udpRealityAwaitIO(t, blocked)
	if !errors.Is(got.err, net.ErrClosed) {
		t.Fatalf("peer Close did not unblock Read: %+v", got)
	}
	blocked = udpRealityStartRead(peerB, 128)
	acceptResult := make(chan error, 1)
	go func() {
		c, err := l.Accept(context.Background())
		if c != nil {
			c.Close()
			err = fmt.Errorf("closed listener returned a connection")
		}
		acceptResult <- err
	}()
	address := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("listener Close: %v", err)
	}
	got = udpRealityAwaitIO(t, blocked)
	if !errors.Is(got.err, net.ErrClosed) {
		t.Fatalf("listener Close did not unblock peer Read: %+v", got)
	}
	select {
	case err := <-acceptResult:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("listener Close did not fail Accept: %v", err)
		}
	case <-time.After(udpRealityTimeout):
		t.Fatal("listener Close left Accept blocked")
	}
	select {
	case <-l.receiverDone:
	default:
		t.Fatal("listener Close returned before the receiver stopped")
	}
	l.mu.Lock()
	remaining := len(l.peers) + len(l.pending)
	l.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("listener retained %d peers/accept entries after Close", remaining)
	}
	rebound, err := tr.Listen(context.Background(), address)
	if err != nil {
		t.Fatalf("reuse listener address: %v", err)
	}
	t.Cleanup(func() { rebound.Close() })
	udpRealityWrite(t, a, "rebound")
	udpRealityRead(t, udpRealityAccept(t, rebound.(*listener)), "rebound")
}

func TestRealityAcceptedReadDeadlinesArePerPeer(t *testing.T) {
	l, a, b, peerA, peerB := udpRealityPeers(t, New(WithReadTimeout(time.Hour)))
	if err := peerA.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	udpRealityWrite(t, a, "queued-after-deadline")
	udpRealityWrite(t, b, "other-peer")
	udpRealityTimeoutError(t, udpRealityAwaitIO(t, udpRealityStartRead(peerA, 128)))
	udpRealityRead(t, peerB, "other-peer")
	third := udpRealityDial(t, New(), l)
	udpRealityWrite(t, third, "new-source")
	udpRealityRead(t, udpRealityAccept(t, l), "new-source")
	if err := peerA.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	got := udpRealityAwaitIO(t, udpRealityStartRead(peerA, 128))
	if got.err != nil || got.data != "queued-after-deadline" {
		t.Fatalf("cleared peer deadline lost its queued packet: %+v", got)
	}
	if err := peerA.SetReadDeadline(time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	blocked := udpRealityStartRead(peerA, 128)
	if err := peerA.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	udpRealityTimeoutError(t, udpRealityAwaitIO(t, blocked))
}

func TestRealityConnectedExplicitReadDeadline(t *testing.T) {
	tr := New(WithReadTimeout(time.Hour))
	l := udpRealityListen(t, tr)
	client := udpRealityDial(t, tr, l)
	udpRealityWrite(t, client, "hello")
	peer := udpRealityAccept(t, l)
	udpRealityRead(t, peer, "hello")
	if err := client.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	udpRealityTimeoutError(t, udpRealityAwaitIO(t, udpRealityStartRead(client, 128)))
	if err := client.SetReadDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	blocked := udpRealityStartRead(client, 128)
	udpRealityWrite(t, peer, "after-clear")
	got := udpRealityAwaitIO(t, blocked)
	if got.err != nil || got.data != "after-clear" {
		t.Fatalf("cleared connected deadline: %+v", got)
	}
}

func TestRealityDefaultAndClearedReadDeadlines(t *testing.T) {
	for _, side := range []string{"accepted", "connected"} {
		t.Run(side, func(t *testing.T) {
			const readTimeout = 25 * time.Millisecond
			tr := New(WithReadTimeout(readTimeout))
			l := udpRealityListen(t, tr)
			client := udpRealityDial(t, tr, l)
			udpRealityWrite(t, client, "hello")
			peer := udpRealityAccept(t, l)
			var c, sender transport.Conn = peer, client
			if side == "connected" {
				c, sender = client, peer
			}
			// Consume the first packet without installing an explicit deadline.
			first := udpRealityAwaitIO(t, udpRealityStartRead(peer, 128))
			if first.err != nil || first.data != "hello" {
				t.Fatalf("initial Read: %+v", first)
			}
			udpRealityTimeoutError(t, udpRealityAwaitIO(t, udpRealityStartRead(c, 128)))
			udpRealityWrite(t, sender, "next-default-read")
			if side == "accepted" {
				udpRealityWaitQueued(t, peer, 1)
			}
			got := udpRealityAwaitIO(t, udpRealityStartRead(c, 128))
			if got.err != nil || got.data != "next-default-read" {
				t.Fatalf("default deadline did not restart for the next Read: %+v", got)
			}
			for _, deadline := range []time.Time{time.Now().Add(udpRealityTimeout), time.Time{}} {
				if err := c.SetReadDeadline(deadline); err != nil {
					t.Fatal(err)
				}
				blocked := udpRealityStartRead(c, 128)
				select {
				case got := <-blocked:
					t.Fatalf("default timeout replaced explicit deadline %v: %+v", deadline, got)
				case <-time.After(4 * readTimeout):
				}
				udpRealityWrite(t, sender, "explicit")
				got := udpRealityAwaitIO(t, blocked)
				if got.err != nil || got.data != "explicit" {
					t.Fatalf("Read with explicit deadline %v: %+v", deadline, got)
				}
			}
		})
	}
}

func TestRealityWriteDeadlinesAndCloseArePerPeer(t *testing.T) {
	l, a, b, peerA, peerB := udpRealityPeers(t, New(WithReadTimeout(udpRealityTimeout)))
	if err := peerA.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	n, err := peerA.Write([]byte("expired"))
	udpRealityTimeoutError(t, udpRealityIOResult{n: n, err: err})
	udpRealityWrite(t, peerB, "unaffected")
	udpRealityRead(t, b, "unaffected")
	if err := peerA.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	udpRealityWrite(t, peerA, "resumed")
	udpRealityRead(t, a, "resumed")

	// Occupy the real serialization gate, so setters/Close must wake a writer
	// without waiting for the socket to become writable or changing another peer.
	l.writeGate <- struct{}{}
	held := true
	defer func() {
		if held {
			<-l.writeGate
		}
	}()
	startWrite := func(c transport.Conn) <-chan udpRealityIOResult {
		result := make(chan udpRealityIOResult, 1)
		go func() {
			n, err := c.Write([]byte("blocked"))
			result <- udpRealityIOResult{n: n, err: err}
		}()
		return result
	}
	blocked := startWrite(peerA)
	if err := peerA.SetWriteDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	udpRealityTimeoutError(t, udpRealityAwaitIO(t, blocked))
	if err := peerA.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatal(err)
	}
	blocked = startWrite(peerA)
	if err := peerA.Close(); err != nil {
		t.Fatal(err)
	}
	if got := udpRealityAwaitIO(t, blocked); got.n != 0 || !errors.Is(got.err, net.ErrClosed) {
		t.Fatalf("peer Close did not unblock waiting Write: %+v", got)
	}
	<-l.writeGate
	held = false
	udpRealityWrite(t, peerB, "after-other-close")
	udpRealityRead(t, b, "after-other-close")
	l.writeGate <- struct{}{}
	held = true
	blocked = startWrite(peerB)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if got := udpRealityAwaitIO(t, blocked); got.n != 0 || !errors.Is(got.err, net.ErrClosed) {
		t.Fatalf("listener Close did not unblock waiting Write: %+v", got)
	}
}

func udpRealitySource(i int) netip.AddrPort {
	return netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(10000+i))
}

func TestRealityQueuesAndPeerTableAreBounded(t *testing.T) {
	t.Run("datagrams", func(t *testing.T) {
		l := udpRealityListen(t, New())
		first := []byte("first")
		l.dispatch(udpRealitySource(0), first)
		first[0] = 'X'
		peer := udpRealityAccept(t, l)
		for i := 1; i < maxPeerDatagrams; i++ {
			l.dispatch(udpRealitySource(0), []byte(fmt.Sprint(i)))
		}
		for i := 0; i < maxPeerDatagrams+2; i++ {
			l.dispatch(udpRealitySource(0), []byte("overflow"))
		}
		peer.mu.Lock()
		queued := peer.queued
		peer.mu.Unlock()
		if queued != maxPeerDatagrams {
			t.Fatalf("queued datagrams = %d, limit = %d", queued, maxPeerDatagrams)
		}
		l.dispatch(udpRealitySource(1), []byte("other"))
		udpRealityRead(t, udpRealityAccept(t, l), "other")
		udpRealityRead(t, peer, "first")
		for i := 1; i < maxPeerDatagrams; i++ {
			udpRealityRead(t, peer, fmt.Sprint(i))
		}
		if err := peer.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
			t.Fatal(err)
		}
		udpRealityTimeoutError(t, udpRealityAwaitIO(t, udpRealityStartRead(peer, 128)))
		peer.mu.Lock()
		queued = peer.queued
		peer.mu.Unlock()
		if queued != 0 {
			t.Fatalf("queue retained %d overflow packets", queued)
		}
		l.dispatch(udpRealitySource(0), []byte("after-overflow"))
		udpRealityRead(t, peer, "after-overflow")
	})
	t.Run("accepts", func(t *testing.T) {
		l := udpRealityListen(t, New())
		for i := 0; i < maxPendingPeers; i++ {
			l.dispatch(udpRealitySource(i), []byte("pending"))
		}
		l.dispatch(udpRealitySource(maxPendingPeers), []byte("dropped"))
		l.dispatch(udpRealitySource(0), []byte("known"))
		l.mu.Lock()
		pending, peers := len(l.pending), len(l.peers)
		overflow := l.peers[udpRealitySource(maxPendingPeers)]
		l.mu.Unlock()
		if pending != maxPendingPeers || peers != maxPendingPeers || overflow != nil {
			t.Fatalf("accept queue overflow: pending=%d peers=%d overflow=%v", pending, peers, overflow)
		}
		first := udpRealityAccept(t, l)
		udpRealityRead(t, first, "pending")
		udpRealityRead(t, first, "known")
		l.dispatch(udpRealitySource(maxPendingPeers), []byte("admitted"))
		for i := 1; i < maxPendingPeers; i++ {
			udpRealityRead(t, udpRealityAccept(t, l), "pending")
		}
		udpRealityRead(t, udpRealityAccept(t, l), "admitted")
	})
	t.Run("peers", func(t *testing.T) {
		l := udpRealityListen(t, New())
		var first *acceptedConn
		for i := 0; i < maxListenerPeers; i++ {
			l.dispatch(udpRealitySource(i), []byte("held"))
			peer := udpRealityAccept(t, l)
			if i == 0 {
				first = peer
			}
		}
		l.dispatch(udpRealitySource(maxListenerPeers), []byte("dropped"))
		l.mu.Lock()
		peers, pending := len(l.peers), len(l.pending)
		overflow := l.peers[udpRealitySource(maxListenerPeers)]
		l.mu.Unlock()
		if peers != maxListenerPeers || pending != 0 || overflow != nil {
			t.Fatalf("peer table overflow: peers=%d pending=%d overflow=%v", peers, pending, overflow)
		}
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
		l.dispatch(udpRealitySource(maxListenerPeers), []byte("reused-slot"))
		peer := udpRealityAccept(t, l)
		udpRealityRead(t, peer, "reused-slot")
		if peer.remote != udpRealitySource(maxListenerPeers) {
			t.Fatalf("reused slot belongs to %s", peer.remote)
		}
	})
}

func TestRealityReceiverFailureClosesPeers(t *testing.T) {
	tr := New()
	l := udpRealityListen(t, tr)
	client := udpRealityDial(t, tr, l)
	udpRealityWrite(t, client, "hello")
	peer := udpRealityAccept(t, l)
	udpRealityRead(t, peer, "hello")
	blocked := udpRealityStartRead(peer, 128)
	if err := l.conn.Close(); err != nil {
		t.Fatal(err)
	}
	got := udpRealityAwaitIO(t, blocked)
	if !errors.Is(got.err, net.ErrClosed) {
		t.Fatalf("receiver failure did not close its peer: %+v", got)
	}
	ctx, cancel := context.WithTimeout(context.Background(), udpRealityTimeout)
	defer cancel()
	if c, err := l.Accept(ctx); c != nil || !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after receiver failure = (%v, %v)", c, err)
	}
}

func TestRealityCapabilitiesAndHealthProvenance(t *testing.T) {
	tr := New()
	if got := tr.Capabilities(); got != (transport.TransportCapabilities{Datagram: true}) {
		t.Fatalf("UDP capabilities overstate datagram service: %+v", got)
	}
	info := tr.Info()
	if info.MuxCapable || info.Reliability != transport.ReliabilityBestEffort || info.Security != transport.SecurityNone {
		t.Fatalf("UDP metadata overstates its guarantees: %+v", info)
	}
	health := tr.Health(context.Background())
	if !health.Alive || health.Latency != 0 || !strings.Contains(health.Error, "passive") ||
		!strings.Contains(health.Error, "no peer reachability probe") {
		t.Fatalf("UDP health lacks passive provenance: %+v", health)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	health = tr.Health(ctx)
	if health.Alive || health.Latency != 0 || health.Error != context.Canceled.Error() {
		t.Fatalf("canceled UDP health = %+v", health)
	}
}
