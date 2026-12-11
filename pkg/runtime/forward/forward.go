package forward

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	tlstransport "github.com/fabric/fabric-runtime/pkg/runtime/transport/tls"
	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
)

type Service interface {
	Serve(context.Context) error
	Close() error
	Ready() <-chan struct{}
	Addr() net.Addr
	Stats() Snapshot
}

type lifecycle struct {
	mu              sync.Mutex
	started, closed bool
	cancel          context.CancelFunc
	done, ready     chan struct{}
	addr            net.Addr
}

func newLifecycle() *lifecycle {
	return &lifecycle{done: make(chan struct{}), ready: make(chan struct{})}
}
func (l *lifecycle) begin(parent context.Context) (context.Context, context.CancelFunc, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.started || l.closed {
		return nil, nil, ErrAlreadyRunning
	}
	l.started = true
	ctx, cancel := context.WithCancel(parent)
	l.cancel = cancel
	return ctx, cancel, nil
}
func (l *lifecycle) finish() {
	l.mu.Lock()
	l.closed = true
	l.cancel = nil
	close(l.done)
	l.mu.Unlock()
}
func (l *lifecycle) bind(addr net.Addr) { l.mu.Lock(); l.addr = addr; close(l.ready); l.mu.Unlock() }
func (l *lifecycle) address() net.Addr  { l.mu.Lock(); defer l.mu.Unlock(); return l.addr }
func (l *lifecycle) close() error {
	l.mu.Lock()
	l.closed = true
	started := l.started
	cancel := l.cancel
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if started {
		<-l.done
	}
	return nil
}

// boundTransport observes the actual bound address without changing the tunnel API.
type boundTransport struct {
	transport.Transport
	bound func(transport.Listener)
}

func (t *boundTransport) Listen(ctx context.Context, address string) (transport.Listener, error) {
	ln, err := t.Transport.Listen(ctx, address)
	if err == nil {
		t.bound(ln)
	}
	return ln, err
}

type Server struct {
	config    ServerConfig
	lifecycle *lifecycle
	metrics   *counters
}

func NewServer(config ServerConfig) (*Server, error) {
	if config.Listen == "" {
		config.Listen = DefaultServerListen
	}
	if err := ValidateEndpoint(config.Listen, true); err != nil {
		return nil, err
	}
	if err := ValidateEndpoint(config.Upstream, false); err != nil {
		return nil, err
	}
	if err := validateIdentity(config.Identity); err != nil {
		return nil, err
	}
	if err := validateSecret(config.Secret); err != nil {
		return nil, err
	}
	var err error
	config.Limits, err = normalizeLimits(config.Limits)
	if err != nil {
		return nil, err
	}
	config.TLSConfig, err = strictTLS(config.TLSConfig, true)
	if err != nil {
		return nil, err
	}
	return &Server{config: config, lifecycle: newLifecycle(), metrics: newCounters("server", config.Listen, config.Upstream)}, nil
}
func (s *Server) Ready() <-chan struct{} { return s.lifecycle.ready }
func (s *Server) Addr() net.Addr         { return s.lifecycle.address() }
func (s *Server) Stats() Snapshot        { return s.metrics.get() }
func (s *Server) Close() error           { return s.lifecycle.close() }

func (s *Server) Serve(parent context.Context) error {
	ctx, cancel, err := s.lifecycle.begin(parent)
	if err != nil {
		return err
	}
	defer s.lifecycle.finish()
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	tr, err := tlstransport.New(tlstransport.WithConfig(s.config.TLSConfig))
	if err != nil {
		return err
	}
	var bound transport.Listener
	observed := &boundTransport{Transport: tr, bound: func(listener transport.Listener) { bound = listener }}
	owner := tunnel.NewServerTunnel(observed, tunnel.TunnelIdentity{PeerID: s.config.Identity, Role: "server", Credential: s.config.Secret}, tunnel.DefaultTunnelCapabilities(), tunnel.WithServerAuth(tunnel.NewPSKAuthenticator(s.config.Secret)))
	var tasks sync.WaitGroup
	defer func() {
		cancel()
		_ = owner.Close()
		if bound != nil {
			_ = bound.Close()
		}
		tasks.Wait()
	}()
	stop := context.AfterFunc(ctx, func() { _ = owner.Close() })
	defer stop()
	if err := owner.Listen(ctx, tunnel.TunnelEndpoint{Address: s.config.Listen, Transport: "tls"}); err != nil {
		return err
	}
	s.metrics.bind(bound.Addr().String())
	s.lifecycle.bind(bound.Addr())
	sessions := make(chan struct{}, s.config.Limits.MaxSessions)
	streams := make(chan struct{}, s.config.Limits.MaxStreams)
	for {
		sess, err := owner.Accept(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("forward: accept tunnel session: %w", err)
		}
		select {
		case sessions <- struct{}{}:
			s.metrics.session(true, false)
			tasks.Add(1)
			go func() {
				defer tasks.Done()
				defer func() { <-sessions; s.metrics.session(false, false) }()
				s.serveSession(ctx, sess, streams)
			}()
		default:
			s.metrics.rejectSession()
			_ = sess.Close()
		}
	}
}

func (s *Server) serveSession(ctx context.Context, sess tunnel.Session, slots chan struct{}) {
	var tasks sync.WaitGroup
	defer func() { _ = sess.Close(); tasks.Wait() }()
	for {
		channel, err := sess.AcceptChannel(ctx)
		if err != nil {
			return
		}
		streamCtx, cancel := context.WithTimeout(ctx, s.config.Limits.StreamTimeout)
		select {
		case slots <- struct{}{}:
			s.metrics.startStream()
			tasks.Add(1)
			go func() {
				defer tasks.Done()
				defer cancel()
				defer func() { <-slots }()
				err := s.serveStream(streamCtx, channel)
				s.metrics.finishStream(err)
			}()
		case <-streamCtx.Done():
			cancel()
			s.metrics.rejectStream()
			closeStream(channel)
			if ctx.Err() != nil {
				return
			}
		}
	}
}

func (s *Server) serveStream(ctx context.Context, channel tunnel.Channel) error {
	framed := newFramedStream(channel)
	defer closeStream(framed)
	dialCtx, cancel := context.WithTimeout(ctx, s.config.Limits.DialTimeout)
	s.metrics.dialAttempt()
	upstream, err := (&net.Dialer{Timeout: s.config.Limits.DialTimeout, KeepAlive: 30 * time.Second}).DialContext(dialCtx, "tcp", s.config.Upstream)
	cancel()
	s.metrics.dialResult(err)
	if err != nil {
		_ = sendStatus(ctx, channel, s.config.Limits.DialTimeout, 1)
		return fmt.Errorf("forward: connect fixed upstream: %w", err)
	}
	defer upstream.Close()
	if err := sendStatus(ctx, channel, s.config.Limits.DialTimeout, 0); err != nil {
		return err
	}
	_, err = bridge(ctx, framed, upstream, s.metrics)
	return err
}

type clientLink struct {
	owner   *tunnel.ClientTunnel
	session tunnel.Session
}
type Client struct {
	config    ClientConfig
	lifecycle *lifecycle
	metrics   *counters
	linkGate  chan struct{}
	link      *clientLink
	linkView  atomic.Pointer[clientLink]
}

func NewClient(config ClientConfig) (*Client, error) {
	if config.Listen == "" {
		config.Listen = DefaultClientListen
	}
	if err := ValidateEndpoint(config.Listen, true); err != nil {
		return nil, err
	}
	if err := ValidateEndpoint(config.Server, false); err != nil {
		return nil, err
	}
	if err := validateIdentity(config.Identity); err != nil {
		return nil, err
	}
	if err := validateSecret(config.Secret); err != nil {
		return nil, err
	}
	var err error
	config.Limits, err = normalizeLimits(config.Limits)
	if err != nil {
		return nil, err
	}
	config.TLSConfig, err = strictTLS(config.TLSConfig, false)
	if err != nil {
		return nil, err
	}
	return &Client{config: config, lifecycle: newLifecycle(), metrics: newCounters("client", config.Listen, config.Server), linkGate: make(chan struct{}, 1)}, nil
}
func (c *Client) Ready() <-chan struct{} { return c.lifecycle.ready }
func (c *Client) Addr() net.Addr         { return c.lifecycle.address() }
func (c *Client) Stats() Snapshot {
	snapshot := c.metrics.get()
	link := c.linkView.Load()
	if link == nil || !link.session.Health(context.Background()).Alive {
		snapshot.ActiveSessions = 0
	}
	return snapshot
}
func (c *Client) Close() error { return c.lifecycle.close() }

func (c *Client) Serve(parent context.Context) error {
	ctx, cancel, err := c.lifecycle.begin(parent)
	if err != nil {
		return err
	}
	defer c.lifecycle.finish()
	defer cancel()
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", c.config.Listen)
	if err != nil {
		return fmt.Errorf("forward: listen locally: %w", err)
	}
	var tasks sync.WaitGroup
	defer func() { cancel(); _ = listener.Close(); tasks.Wait(); c.closeLink() }()
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	defer stop()
	c.metrics.bind(listener.Addr().String())
	c.lifecycle.bind(listener.Addr())
	slots := make(chan struct{}, c.config.Limits.MaxStreams)
	for {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
		conn, err := listener.Accept()
		if err != nil {
			<-slots
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("forward: accept local connection: %w", err)
		}
		c.metrics.startStream()
		tasks.Add(1)
		go func() {
			defer tasks.Done()
			defer func() { <-slots }()
			streamCtx, stop := context.WithTimeout(ctx, c.config.Limits.StreamTimeout)
			defer stop()
			err := c.serveStream(streamCtx, conn)
			c.metrics.finishStream(err)
		}()
	}
}

func (c *Client) serveStream(ctx context.Context, conn net.Conn) (result error) {
	defer func() {
		if result != nil {
			abortTCP(conn)
		}
		_ = conn.Close()
	}()
	for attempt := 0; attempt < 2; attempt++ {
		channel, err := c.openChannel(ctx)
		if err != nil {
			return err
		}
		if err := receiveStatus(ctx, channel, c.config.Limits.DialTimeout); err != nil {
			closeStream(channel)
			if attempt == 0 && ctx.Err() == nil && (errors.Is(err, tunnel.ErrTunnelClosed) || errors.Is(err, tunnel.ErrSessionClosed) || errors.Is(err, tunnel.ErrChannelClosed) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed)) {
				continue
			}
			return err
		}
		framed := newFramedStream(channel)
		defer closeStream(framed)
		_, err = bridge(ctx, conn, framed, c.metrics)
		return err
	}
	return tunnel.ErrSessionClosed
}

// openChannel may redial before payload forwarding starts. It never replays stream data.
func (c *Client) openChannel(ctx context.Context) (tunnel.Channel, error) {
	select {
	case c.linkGate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-c.linkGate }()
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if c.link != nil && !c.link.session.Health(context.Background()).Alive {
			c.closeLink()
		}
		if c.link == nil {
			tr, err := tlstransport.New(tlstransport.WithConfig(c.config.TLSConfig))
			if err != nil {
				return nil, err
			}
			owner := tunnel.NewClientTunnel(tr, tunnel.TunnelIdentity{PeerID: c.config.Identity, Role: "client", Credential: c.config.Secret}, tunnel.DefaultTunnelCapabilities(), tunnel.WithClientAuth(tunnel.NewPSKAuthenticator(c.config.Secret)))
			dialCtx, cancel := context.WithTimeout(ctx, c.config.Limits.DialTimeout)
			c.metrics.dialAttempt()
			sess, err := owner.Dial(dialCtx, tunnel.TunnelEndpoint{Address: c.config.Server, Transport: "tls"})
			cancel()
			c.metrics.dialResult(err)
			if err != nil {
				_ = owner.Close()
				return nil, fmt.Errorf("forward: authenticate tunnel: %w", err)
			}
			c.link = &clientLink{owner: owner, session: sess}
			c.metrics.session(true, true)
			c.linkView.Store(c.link)
		}
		channel, err := c.link.session.OpenChannel(ctx)
		if err == nil {
			return channel, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if c.link.session.Health(context.Background()).Alive {
			return nil, err
		}
		c.closeLink()
	}
	return nil, tunnel.ErrSessionClosed
}

// Caller holds linkGate, or has joined every stream handler during shutdown.
func (c *Client) closeLink() {
	if c.link != nil {
		c.linkView.Store(nil)
		_ = c.link.owner.Close()
		c.link = nil
		c.metrics.session(false, true)
	}
}

func closeStream(stream io.ReadWriteCloser) {
	if rd, ok := stream.(deadlineReader); ok {
		_ = rd.SetReadDeadline(time.Now())
	}
	if wd, ok := stream.(deadlineWriter); ok {
		_ = wd.SetWriteDeadline(time.Now())
	}
	_ = stream.Close()
}

// Only a status is sent over the channel. Destinations always come from server configuration.
var statusMagic = [4]byte{'F', 'F', 'W', '2'}

func statusDeadline(ctx context.Context, channel tunnel.Channel, timeout time.Duration) func() {
	deadline := time.Now().Add(timeout)
	if until, ok := ctx.Deadline(); ok && until.Before(deadline) {
		deadline = until
	}
	_ = channel.SetReadDeadline(deadline)
	_ = channel.SetWriteDeadline(deadline)
	finished := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = channel.SetReadDeadline(time.Now())
		_ = channel.SetWriteDeadline(time.Now())
		close(finished)
	})
	return func() {
		if !stop() {
			<-finished
		}
		_ = channel.SetReadDeadline(time.Time{})
		_ = channel.SetWriteDeadline(time.Time{})
	}
}
func sendStatus(ctx context.Context, channel tunnel.Channel, timeout time.Duration, status byte) error {
	cleanup := statusDeadline(ctx, channel, timeout)
	defer cleanup()
	payload := [5]byte{statusMagic[0], statusMagic[1], statusMagic[2], statusMagic[3], status}
	n, err := channel.Write(payload[:])
	if err != nil {
		return fmt.Errorf("forward: send upstream status: %w", err)
	}
	if n != len(payload) {
		return io.ErrShortWrite
	}
	if err := channel.Flush(); err != nil {
		return fmt.Errorf("forward: flush upstream status: %w", err)
	}
	return nil
}
func receiveStatus(ctx context.Context, channel tunnel.Channel, timeout time.Duration) error {
	cleanup := statusDeadline(ctx, channel, timeout)
	defer cleanup()
	var payload [5]byte
	if _, err := io.ReadFull(channel, payload[:]); err != nil {
		return fmt.Errorf("forward: read upstream status: %w", err)
	}
	magic := [4]byte{payload[0], payload[1], payload[2], payload[3]}
	if magic != statusMagic {
		return errors.New("forward: invalid upstream status protocol")
	}
	if payload[4] == 1 {
		return ErrUpstreamUnavailable
	}
	if payload[4] != 0 {
		return errors.New("forward: invalid upstream status")
	}
	return nil
}

var _ Service = (*Server)(nil)
var _ Service = (*Client)(nil)
