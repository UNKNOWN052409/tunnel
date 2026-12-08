// Package tls implements the TLS transport — wraps TCP with TLS encryption.
package tls

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

const defaultTimeout = 10 * time.Second

// Transport implements transport.Transport for TLS.
type Transport struct {
	config      *tls.Config
	dialTimeout time.Duration
}

// Option configures the TLS transport.
type Option func(*Transport)

// WithConfig sets the TLS configuration.
func WithConfig(cfg *tls.Config) Option {
	return func(t *Transport) { t.config = cfg }
}

// New creates a TLS transport with a cloned configuration.
func New(opts ...Option) (*Transport, error) {
	t := &Transport{
		dialTimeout: defaultTimeout,
	}
	for _, o := range opts {
		o(t)
	}
	if t.config == nil {
		t.config = &tls.Config{
			MinVersion: tls.VersionTLS13,
		}
	}
	// Clone to prevent external mutation.
	t.config = t.config.Clone()
	return t, nil
}

func boundedContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

func (t *Transport) Dial(ctx context.Context, endpoint string) (transport.Conn, error) {
	timeout := t.dialTimeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	ctx, cancel := boundedContext(ctx, timeout)
	defer cancel()
	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{Timeout: timeout},
		Config:    t.config,
	}
	conn, err := dialer.DialContext(ctx, "tcp", endpoint)
	if err != nil {
		return nil, mapTLSError(err)
	}
	if err := ctx.Err(); err != nil {
		conn.Close()
		return nil, mapTLSError(err)
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

func (t *Transport) Listen(ctx context.Context, address string) (transport.Listener, error) {
	if err := ctx.Err(); err != nil {
		return nil, mapTLSError(err)
	}
	if t.config == nil || (len(t.config.Certificates) == 0 && t.config.GetCertificate == nil && t.config.GetConfigForClient == nil) {
		return nil, errors.New("tls: server certificate configuration is required")
	}
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", address)
	if err != nil {
		return nil, mapTLSError(err)
	}
	if err := ctx.Err(); err != nil {
		ln.Close()
		return nil, mapTLSError(err)
	}
	return &listener{
		ln:               ln.(*net.TCPListener),
		config:           t.config,
		handshakeTimeout: t.dialTimeout,
		acceptToken:      make(chan struct{}, 1),
		done:             make(chan struct{}),
		pending:          make(map[net.Conn]context.CancelFunc),
	}, nil
}

func (t *Transport) Info() transport.TransportInfo {
	return transport.TransportInfo{
		Name:        "tls",
		Version:     "1.0.0",
		Security:    transport.SecurityStream,
		Reliability: transport.ReliabilityReliable,
		Latency:     transport.LatencyMedium,
		MuxCapable:  false,
		Platforms:   []string{"linux", "darwin", "windows"},
	}
}

func (t *Transport) Capabilities() transport.TransportCapabilities {
	return transport.TransportCapabilities{
		Encryption:  true,
		Multiplex:   false,
		Ordered:     true,
		Reliable:    true,
		FlowControl: true,
		Congestion:  true,
		Datagram:    false,
	}
}

// VerifiesServerIdentity reports the certificate policy used by Dial.
func (t *Transport) VerifiesServerIdentity() bool {
	return t.config != nil && !t.config.InsecureSkipVerify
}

func (t *Transport) Health(ctx context.Context) transport.TransportHealth {
	if err := ctx.Err(); err != nil {
		return transport.TransportHealth{Error: err.Error()}
	}
	if t.config == nil {
		return transport.TransportHealth{Error: "TLS configuration is missing"}
	}
	if t.config.MinVersion != 0 && t.config.MaxVersion != 0 && t.config.MinVersion > t.config.MaxVersion {
		return transport.TransportHealth{Error: "TLS minimum version exceeds maximum version"}
	}
	// Alive preserves passive readiness; this API has no endpoint to probe.
	return transport.TransportHealth{Alive: true, Error: "passive TLS configuration readiness; endpoint health not probed"}
}

type listener struct {
	ln               *net.TCPListener
	config           *tls.Config
	handshakeTimeout time.Duration
	acceptToken      chan struct{}
	done             chan struct{}
	mu               sync.Mutex
	closed           bool
	pending          map[net.Conn]context.CancelFunc
}

// accept serializes changes to the listener deadline, not TLS handshakes.
func (l *listener) accept(ctx context.Context) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case l.acceptToken <- struct{}{}:
		defer func() { <-l.acceptToken }()
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.done:
		return nil, net.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-l.done:
		return nil, net.ErrClosed
	default:
	}

	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		l.ln.SetDeadline(time.Now())
		close(interrupted)
	})
	conn, err := l.ln.Accept()
	if !stop() {
		<-interrupted
	}
	resetErr := l.ln.SetDeadline(time.Time{})
	if ctx.Err() != nil {
		if conn != nil {
			conn.Close()
		}
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	if resetErr != nil {
		conn.Close()
		return nil, resetErr
	}
	return conn, nil
}

func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	raw, err := l.accept(ctx)
	if err != nil {
		return nil, mapTLSError(err)
	}
	handshakeCtx, cancel := boundedContext(ctx, l.handshakeTimeout)
	defer cancel()
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		raw.Close()
		return nil, net.ErrClosed
	}
	l.pending[raw] = cancel
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		delete(l.pending, raw)
		l.mu.Unlock()
	}()

	conn := tls.Server(raw, l.config)
	if err := conn.HandshakeContext(handshakeCtx); err != nil {
		raw.Close()
		return nil, l.handshakeError(err)
	}
	if err := handshakeCtx.Err(); err != nil {
		raw.Close()
		return nil, l.handshakeError(err)
	}
	l.mu.Lock()
	delete(l.pending, raw)
	closed := l.closed
	l.mu.Unlock()
	if closed {
		raw.Close()
		return nil, net.ErrClosed
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

func (l *listener) handshakeError(err error) error {
	l.mu.Lock()
	closed := l.closed
	l.mu.Unlock()
	if closed {
		return errors.Join(net.ErrClosed, mapTLSError(err))
	}
	return mapTLSError(err)
}

func (l *listener) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return net.ErrClosed
	}
	l.closed = true
	close(l.done)
	err := l.ln.Close()
	for conn, cancel := range l.pending {
		cancel()
		conn.Close()
	}
	return err
}

func (l *listener) Addr() net.Addr { return l.ln.Addr() }

func mapTLSError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, context.Canceled):
		return err
	case errors.Is(err, context.DeadlineExceeded):
		return errors.Join(transport.ErrTimeout, err)
	case isTLSError(err):
		return errors.Join(transport.ErrTLSFailure, err)
	default:
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return errors.Join(transport.ErrTimeout, err)
		}
		return err
	}
}

func isTLSError(err error) bool {
	var recordErr tls.RecordHeaderError
	var verificationErr *tls.CertificateVerificationError
	return errors.As(err, &recordErr) || errors.As(err, &verificationErr)
}

var _ transport.Transport = (*Transport)(nil)
var _ transport.Listener = (*listener)(nil)
