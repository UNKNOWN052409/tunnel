// Package udp implements the UDP transport.
// UDP is datagram-oriented; the Conn interface maps each Read to one datagram
// and each Write to one datagram. A listener demultiplexes datagrams by source
// address through bounded queues. This does not add reliability, ordering,
// authentication, or stream multiplexing to UDP.
package udp

import (
	"context"
	"net"
	"net/netip"
	"os"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

// Transport implements transport.Transport for UDP.
type Transport struct {
	dialTimeout time.Duration
	readTimeout time.Duration
}

// Option configures the UDP transport.
type Option func(*Transport)

// WithReadTimeout sets the default timeout for each read on dialed and accepted
// connections. A nonpositive value disables it. SetReadDeadline overrides the
// default, including when given a zero time to disable read deadlines.
func WithReadTimeout(d time.Duration) Option {
	return func(t *Transport) { t.readTimeout = d }
}

// New creates a UDP transport.
func New(opts ...Option) *Transport {
	t := &Transport{
		dialTimeout: 10 * time.Second,
		readTimeout: 30 * time.Second,
	}
	for _, o := range opts {
		o(t)
	}
	return t
}

func (t *Transport) Dial(ctx context.Context, endpoint string) (transport.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dialer := net.Dialer{Timeout: t.dialTimeout}
	conn, err := dialer.DialContext(ctx, "udp", endpoint)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		conn.Close()
		return nil, err
	}
	// The "udp" network always returns a *net.UDPConn. The context controls
	// establishment only; cancellation after success does not close the socket.
	return &datagramConn{Conn: conn.(*net.UDPConn), readTimeout: t.readTimeout}, nil
}

func (t *Transport) Listen(ctx context.Context, address string) (transport.Listener, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var config net.ListenConfig
	conn, err := config.ListenPacket(ctx, "udp", address)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		conn.Close()
		return nil, err
	}
	l := &listener{
		conn:          conn.(*net.UDPConn),
		readTimeout:   t.readTimeout,
		peers:         make(map[netip.AddrPort]*acceptedConn),
		pending:       make([]*acceptedConn, 0, maxPendingPeers),
		acceptChanged: make(chan struct{}),
		receiverDone:  make(chan struct{}),
		writeGate:     make(chan struct{}, 1),
	}
	go l.receive()
	return l, nil
}

func (t *Transport) Info() transport.TransportInfo {
	return transport.TransportInfo{
		Name:        "udp",
		Version:     "1.0.0",
		Security:    transport.SecurityNone,
		Reliability: transport.ReliabilityBestEffort,
		Latency:     transport.LatencyLow,
		MuxCapable:  false,
		Platforms:   []string{"linux", "darwin", "windows"},
	}
}

func (t *Transport) Capabilities() transport.TransportCapabilities {
	return transport.TransportCapabilities{
		Encryption:  false,
		Multiplex:   false,
		Ordered:     false,
		Reliable:    false,
		FlowControl: false,
		Congestion:  false,
		Datagram:    true,
	}
}

func (t *Transport) Health(ctx context.Context) transport.TransportHealth {
	if err := ctx.Err(); err != nil {
		return transport.TransportHealth{Error: err.Error()}
	}
	return transport.TransportHealth{
		Alive: true,
		Error: "passive UDP transport availability only; no peer reachability probe",
	}
}

// datagramConn wraps a connected UDP connection to implement transport.Conn.
type datagramConn struct {
	Conn            *net.UDPConn
	readTimeout     time.Duration
	readMu          sync.Mutex
	writeMu         sync.Mutex
	deadlineMu      sync.Mutex
	readDeadlineSet bool
}

func (c *datagramConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	c.deadlineMu.Lock()
	var err error
	if !c.readDeadlineSet && c.readTimeout > 0 {
		err = c.Conn.SetReadDeadline(time.Now().Add(c.readTimeout))
	}
	c.deadlineMu.Unlock()
	if err != nil {
		return 0, err
	}
	n, _, err := c.Conn.ReadFromUDPAddrPort(p)
	return n, err
}

func (c *datagramConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.Conn.Write(p)
}

func (c *datagramConn) Close() error { return c.Conn.Close() }

func (c *datagramConn) LocalAddr() net.Addr  { return c.Conn.LocalAddr() }
func (c *datagramConn) RemoteAddr() net.Addr { return c.Conn.RemoteAddr() }

func (c *datagramConn) SetReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.readDeadlineSet = true
	return c.Conn.SetReadDeadline(t)
}

func (c *datagramConn) SetWriteDeadline(t time.Time) error { return c.Conn.SetWriteDeadline(t) }
func (c *datagramConn) Flush() error                       { return nil }

// Limits apply per listener. Full peer queues drop the newest datagram; a full
// accept queue or peer table drops datagrams from new sources. Existing peers
// keep receiving independently. Callers must close peers to release their slots;
// there is no idle eviction. At most 64 MiB of payload can be queued.
const (
	maxListenerPeers = 64
	maxPendingPeers  = 32
	maxPeerDatagrams = 16
	maxDatagramSize  = 65536
)

// Only receive reads the shared socket. Peers write through that socket so
// replies retain the listener's source port. writeGate serializes writes and
// scopes the socket's write deadline to the peer currently holding it.
type listener struct {
	conn          *net.UDPConn
	readTimeout   time.Duration
	mu            sync.Mutex
	peers         map[netip.AddrPort]*acceptedConn
	pending       []*acceptedConn
	acceptChanged chan struct{}
	closeErr      error
	receiverDone  chan struct{}
	writeGate     chan struct{}
}

func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	for {
		l.mu.Lock()
		if err := ctx.Err(); err != nil {
			l.mu.Unlock()
			return nil, err
		}
		if l.closeErr != nil {
			err := l.closeErr
			l.mu.Unlock()
			return nil, err
		}
		if len(l.pending) > 0 {
			peer := l.pending[0]
			copy(l.pending, l.pending[1:])
			l.pending[len(l.pending)-1] = nil
			l.pending = l.pending[:len(l.pending)-1]
			l.mu.Unlock()
			return peer, nil
		}
		changed := l.acceptChanged
		l.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

func (l *listener) Close() error {
	err := l.shutdown(net.ErrClosed)
	<-l.receiverDone
	return err
}

func (l *listener) Addr() net.Addr { return l.conn.LocalAddr() }

func (l *listener) receive() {
	defer close(l.receiverDone)
	buf := make([]byte, maxDatagramSize)
	for {
		n, remote, err := l.conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			l.shutdown(err)
			return
		}
		l.dispatch(remote, buf[:n])
	}
}

func (l *listener) dispatch(remote netip.AddrPort, packet []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closeErr != nil {
		return
	}
	peer := l.peers[remote]
	if peer == nil {
		if len(l.peers) >= maxListenerPeers || len(l.pending) >= maxPendingPeers {
			return
		}
		peer = &acceptedConn{
			listener:     l,
			remote:       remote,
			readTimeout:  l.readTimeout,
			done:         make(chan struct{}),
			readChanged:  make(chan struct{}),
			writeChanged: make(chan struct{}),
		}
		l.peers[remote] = peer
		l.pending = append(l.pending, peer)
		close(l.acceptChanged)
		l.acceptChanged = make(chan struct{})
	}
	peer.mu.Lock()
	defer peer.mu.Unlock()
	if peer.closeErr == nil && peer.queued < maxPeerDatagrams {
		// The receiver reuses its buffer, so queued datagrams own their bytes.
		buf := make([]byte, len(packet))
		copy(buf, packet)
		tail := (peer.head + peer.queued) % maxPeerDatagrams
		peer.packets[tail] = buf
		peer.queued++ // Count packets separately: a zero-length packet is valid.
		close(peer.readChanged)
		peer.readChanged = make(chan struct{})
	}
}

func (l *listener) shutdown(cause error) error {
	l.mu.Lock()
	if l.closeErr != nil {
		l.mu.Unlock()
		return net.ErrClosed
	}
	l.closeErr = cause
	close(l.acceptChanged)
	for _, peer := range l.peers {
		peer.mu.Lock()
		peer.closeLocked(cause)
		peer.mu.Unlock()
	}
	l.peers = nil
	l.pending = nil
	l.mu.Unlock()
	return l.conn.Close()
}

// acceptedConn owns a bounded datagram queue, never a socket reader. The lock
// order, when both are needed, is listener.mu followed by acceptedConn.mu.
type acceptedConn struct {
	listener        *listener
	remote          netip.AddrPort
	readTimeout     time.Duration
	mu              sync.Mutex
	packets         [maxPeerDatagrams][]byte
	head            int
	queued          int
	done            chan struct{}
	closeErr        error
	readChanged     chan struct{}
	writeChanged    chan struct{}
	readDeadlineSet bool
	readDeadline    time.Time
	writeDeadline   time.Time
	writing         bool // Holds listener.writeGate while using the socket deadline.
}

func (c *acceptedConn) Read(p []byte) (int, error) {
	var defaultDeadline time.Time
	if c.readTimeout > 0 {
		defaultDeadline = time.Now().Add(c.readTimeout)
	}
	for {
		c.mu.Lock()
		if c.closeErr != nil {
			err := c.opError("read", c.closeErr)
			c.mu.Unlock()
			return 0, err
		}
		deadline := defaultDeadline
		if c.readDeadlineSet {
			deadline = c.readDeadline
		}
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			c.mu.Unlock()
			return 0, c.opError("read", os.ErrDeadlineExceeded)
		}
		if c.queued > 0 {
			packet := c.packets[c.head]
			c.packets[c.head] = nil
			c.head = (c.head + 1) % maxPeerDatagrams
			c.queued--
			c.mu.Unlock()
			// A short buffer truncates and consumes exactly one datagram.
			return copy(p, packet), nil
		}
		changed := c.readChanged
		c.mu.Unlock()
		timer, expired := timerUntil(deadline)
		select {
		case <-c.done:
		case <-changed:
		case <-expired:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (c *acceptedConn) Write(p []byte) (int, error) {
	for {
		c.mu.Lock()
		if c.closeErr != nil {
			err := c.opError("write", c.closeErr)
			c.mu.Unlock()
			return 0, err
		}
		deadline := c.writeDeadline
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			c.mu.Unlock()
			return 0, c.opError("write", os.ErrDeadlineExceeded)
		}
		changed := c.writeChanged
		c.mu.Unlock()
		timer, expired := timerUntil(deadline)
		select {
		case c.listener.writeGate <- struct{}{}:
			if timer != nil {
				timer.Stop()
			}
			return c.writePacket(p)
		case <-c.done:
		case <-changed:
		case <-expired:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// writePacket holds writeGate, including while setting/resetting the shared
// socket deadline. Only this peer's setters/Close may change it during a write.
func (c *acceptedConn) writePacket(p []byte) (int, error) {
	defer func() { <-c.listener.writeGate }()
	c.mu.Lock()
	if c.closeErr != nil {
		err := c.opError("write", c.closeErr)
		c.mu.Unlock()
		return 0, err
	}
	if !c.writeDeadline.IsZero() && !time.Now().Before(c.writeDeadline) {
		c.mu.Unlock()
		return 0, c.opError("write", os.ErrDeadlineExceeded)
	}
	if err := c.listener.conn.SetWriteDeadline(c.writeDeadline); err != nil {
		c.mu.Unlock()
		return 0, err
	}
	c.writing = true
	c.mu.Unlock()
	n, err := c.listener.conn.WriteToUDPAddrPort(p, c.remote)
	c.mu.Lock()
	c.writing = false
	_ = c.listener.conn.SetWriteDeadline(time.Time{})
	if c.closeErr != nil && err != nil {
		err = c.opError("write", c.closeErr)
	}
	c.mu.Unlock()
	return n, err
}

func (c *acceptedConn) Close() error {
	l := c.listener
	l.mu.Lock()
	defer l.mu.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closeErr != nil {
		return c.opError("close", c.closeErr)
	}
	c.closeLocked(net.ErrClosed)
	if l.peers[c.remote] == c {
		delete(l.peers, c.remote)
	}
	for i, peer := range l.pending {
		if peer == c {
			copy(l.pending[i:], l.pending[i+1:])
			l.pending[len(l.pending)-1] = nil
			l.pending = l.pending[:len(l.pending)-1]
			break
		}
	}
	return nil
}

func (c *acceptedConn) closeLocked(cause error) {
	c.closeErr = cause
	clear(c.packets[:])
	c.queued = 0
	close(c.done)
	if c.writing {
		_ = c.listener.conn.SetWriteDeadline(time.Now())
	}
}

func (c *acceptedConn) LocalAddr() net.Addr  { return c.listener.Addr() }
func (c *acceptedConn) RemoteAddr() net.Addr { return net.UDPAddrFromAddrPort(c.remote) }

func (c *acceptedConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closeErr != nil {
		return c.opError("set", c.closeErr)
	}
	c.readDeadlineSet = true
	c.readDeadline = t
	close(c.readChanged)
	c.readChanged = make(chan struct{})
	return nil
}

func (c *acceptedConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closeErr != nil {
		return c.opError("set", c.closeErr)
	}
	c.writeDeadline = t
	close(c.writeChanged)
	c.writeChanged = make(chan struct{})
	if c.writing {
		return c.listener.conn.SetWriteDeadline(t)
	}
	return nil
}

func (c *acceptedConn) Flush() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closeErr != nil {
		return c.opError("flush", c.closeErr)
	}
	return nil
}

func (c *acceptedConn) opError(op string, err error) error {
	return &net.OpError{Op: op, Net: "udp", Source: c.LocalAddr(), Addr: c.RemoteAddr(), Err: err}
}

func timerUntil(deadline time.Time) (*time.Timer, <-chan time.Time) {
	if deadline.IsZero() {
		return nil, nil
	}
	timer := time.NewTimer(time.Until(deadline))
	return timer, timer.C
}

var _ transport.Transport = (*Transport)(nil)
var _ transport.Listener = (*listener)(nil)
var _ transport.Conn = (*datagramConn)(nil)
var _ transport.Conn = (*acceptedConn)(nil)
