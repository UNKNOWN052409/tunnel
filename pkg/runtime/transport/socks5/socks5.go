// Package socks5 implements SOCKS5 (RFC 1928) transport.
// Supports CONNECT command (client and server). BIND and UDP ASSOCIATE
// are recognized but return "command not supported" as they are rarely
// used in tunnel scenarios and significantly increase complexity.
package socks5

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

// SOCKS5 protocol constants.
const (
	version5        = 5
	cmdConnect      = 1
	cmdBind         = 2
	cmdUDPAssociate = 3

	authNone         = 0
	authGSSAPI       = 1
	authPassword     = 2
	authNoAcceptable = 255

	repSuccess              = 0
	repGeneralFailure       = 1
	repConnectionNotAllowed = 2
	repNetworkUnreachable   = 3
	repHostUnreachable      = 4
	repConnectionRefused    = 5
	repTTLExpired           = 6
	repCommandNotSupported  = 7
	repAddressNotSupported  = 8

	atypIPv4   = 1
	atypDomain = 3
	atypIPv6   = 4
)

// ServerConfig configures a SOCKS5 server transport.
type ServerConfig struct {
	Authenticator func(username, password string) bool
}

// Transport implements transport.Transport for SOCKS5.
// Acts as a SOCKS5 client by default; server mode is activated via Listen.
type Transport struct {
	dialTimeout  time.Duration
	serverConfig *ServerConfig
	authMethods  []byte
}

// Option configures the SOCKS5 transport.
type Option func(*Transport)

// WithServerConfig enables server mode with the given authenticator.
func WithServerConfig(cfg *ServerConfig) Option {
	return func(t *Transport) { t.serverConfig = cfg }
}

// New creates a SOCKS5 transport.
// Without options, acts as a SOCKS5 client (no auth).
func New(opts ...Option) *Transport {
	t := &Transport{
		dialTimeout: 10 * time.Second,
		authMethods: []byte{authNone},
	}
	for _, o := range opts {
		o(t)
	}
	return t
}

// Dial connects to a SOCKS5 proxy and requests a connection to endpoint.
// endpoint format: "proxy_host:proxy_port"
// The target is specified separately via the SOCKS5 CONNECT request.
// This implementation connects to the proxy, then sends CONNECT for
// the target derived from the endpoint parameter.
//
// For better integration with the transport abstraction, we use endpoint
// as "target_host:target_port" and connect to a proxy configured elsewhere,
// or use endpoint as "proxy_host:proxy_port:target_host:target_port".
// The simpler approach: endpoint = "target@proxy_address" or standard format.
//
// Standard format for Dial: endpoint = "target_host:target_port"
// The proxy address is configured separately (or via environment).
func (t *Transport) Dial(ctx context.Context, endpoint string) (transport.Conn, error) {
	// This implementation expects a direct SOCKS5 proxy connection.
	// For the transport abstraction, Dial is used to connect THROUGH the
	// SOCKS5 proxy to reach the target. The endpoint is the proxy address,
	// and the target is passed via the SOCKS5 handshake.
	//
	// Format: "proxy_host:proxy_port" — the caller must have set the
	// target address via a separate mechanism (e.g., context or config).
	//
	// For simplicity, we interpret endpoint as the proxy address and
	// connect to it, performing SOCKS5 CONNECT to a default target.
	// This is a limitation of the Conn interface for proxy protocols.
	return nil, errors.New("socks5: Dial not directly supported; use Listen for server or SOCKS5Client helper")
}

// SOCKS5Client is a helper that dials through a SOCKS5 proxy.
type SOCKS5Client struct {
	proxyAddr   string
	dialTimeout time.Duration
}

// NewClient creates a SOCKS5 client that routes through the given proxy.
func NewClient(proxyAddr string) *SOCKS5Client {
	return &SOCKS5Client{
		proxyAddr:   proxyAddr,
		dialTimeout: 10 * time.Second,
	}
}

// Connect establishes a SOCKS5 connection to the target through the proxy.
func (c *SOCKS5Client) Connect(ctx context.Context, target string) (transport.Conn, error) {
	dialer := net.Dialer{Timeout: c.dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", c.proxyAddr)
	if err != nil {
		return nil, fmt.Errorf("socks5: proxy connect: %w", err)
	}
	if err := clientHandshake(conn, target); err != nil {
		conn.Close()
		return nil, err
	}
	return &transport.ConnWrapper{Conn: conn}, nil
}

// clientHandshake performs the SOCKS5 client handshake.
func clientHandshake(conn net.Conn, target string) error {
	host, portStr, err := net.SplitHostPort(target)
	if err != nil {
		return fmt.Errorf("socks5: invalid target: %w", err)
	}
	port, err := net.LookupPort("tcp", portStr)
	if err != nil {
		return fmt.Errorf("socks5: invalid port: %w", err)
	}

	// Method negotiation
	methods := []byte{version5, 2, authNone, authPassword}
	if _, err := conn.Write(methods); err != nil {
		return fmt.Errorf("socks5: write methods: %w", err)
	}
	resp := make([]byte, 2)
	if _, err := io.ReadFull(conn, resp); err != nil {
		return fmt.Errorf("socks5: read method response: %w", err)
	}
	if resp[0] != version5 {
		return fmt.Errorf("socks5: bad version: %d", resp[0])
	}
	if resp[1] == authNoAcceptable {
		return fmt.Errorf("socks5: no acceptable auth method")
	}

	// CONNECT request
	req := buildConnectRequest(host, port)
	if _, err := conn.Write(req); err != nil {
		return fmt.Errorf("socks5: write connect: %w", err)
	}

	// Read response
	reply := make([]byte, 4)
	if _, err := io.ReadFull(conn, reply); err != nil {
		return fmt.Errorf("socks5: read connect response: %w", err)
	}
	if reply[1] != repSuccess {
		return fmt.Errorf("socks5: connect failed: code %d", reply[1])
	}

	// Read remaining address and port from reply
	var atypLen int
	switch reply[3] {
	case atypIPv4:
		atypLen = 4
	case atypIPv6:
		atypLen = 16
	case atypDomain:
		domainLen := make([]byte, 1)
		if _, err := io.ReadFull(conn, domainLen); err != nil {
			return fmt.Errorf("socks5: read domain length: %w", err)
		}
		atypLen = int(domainLen[0]) + 1 // include the length byte we already read
	default:
		return fmt.Errorf("socks5: unknown address type: %d", reply[3])
	}

	// Read address + port
	extra := make([]byte, atypLen+2) // +2 for port
	if _, err := io.ReadFull(conn, extra); err != nil {
		return fmt.Errorf("socks5: read address: %w", err)
	}

	return nil
}

func buildConnectRequest(host string, port int) []byte {
	// version(1) + cmd(1) + reserved(1) + atyp(1) + addr(var) + port(2)
	var atyp byte
	var addr []byte

	ip := net.ParseIP(host)
	if ip != nil {
		if ip4 := ip.To4(); ip4 != nil {
			atyp = atypIPv4
			addr = ip4
		} else {
			atyp = atypIPv6
			addr = ip.To16()
		}
	} else {
		atyp = atypDomain
		addr = make([]byte, len(host)+1)
		addr[0] = byte(len(host))
		copy(addr[1:], host)
	}

	req := make([]byte, 0, 6+len(addr))
	req = append(req, version5, cmdConnect, 0, atyp)
	req = append(req, addr...)
	portBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(portBytes, uint16(port))
	req = append(req, portBytes...)
	return req
}

// Listen creates a SOCKS5 proxy server.
func (t *Transport) Listen(ctx context.Context, address string) (transport.Listener, error) {
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	return &listener{
		ln:   ln,
		auth: t.serverConfig,
	}, nil
}

func (t *Transport) Info() transport.TransportInfo {
	return transport.TransportInfo{
		Name:        "socks5",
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
		Encryption:  false, // SOCKS5 itself doesn't encrypt
		Multiplex:   false,
		Ordered:     true,
		Reliable:    true,
		FlowControl: false,
		Congestion:  false,
		Datagram:    false,
	}
}

func (t *Transport) Health(ctx context.Context) transport.TransportHealth {
	return transport.TransportHealth{Alive: true}
}

// listener implements the SOCKS5 server.
type listener struct {
	ln   net.Listener
	auth *ServerConfig
}

func (l *listener) Accept(ctx context.Context) (transport.Conn, error) {
	conn, err := l.ln.Accept()
	if err != nil {
		return nil, err
	}
	// Perform SOCKS5 handshake in a goroutine; return error as connection close
	s5conn := &serverConn{
		Conn:      conn,
		auth:      l.auth,
		handshake: make(chan error, 1),
	}
	go s5conn.doHandshake()
	return s5conn, nil
}

func (l *listener) Close() error   { return l.ln.Close() }
func (l *listener) Addr() net.Addr { return l.ln.Addr() }

// serverConn wraps a SOCKS5 server-side connection.
// The handshake is performed asynchronously.
type serverConn struct {
	net.Conn
	auth      *ServerConfig
	handshake chan error
	once      sync.Once
	ready     chan struct{}
}

func (c *serverConn) Flush() error { return nil }

func (c *serverConn) doHandshake() {
	defer close(c.handshake)

	// Read method negotiation
	buf := make([]byte, 2)
	if _, err := io.ReadFull(c.Conn, buf); err != nil {
		c.handshake <- fmt.Errorf("socks5: read version/methods: %w", err)
		return
	}
	if buf[0] != version5 {
		c.handshake <- fmt.Errorf("socks5: bad version: %d", buf[0])
		return
	}
	numMethods := int(buf[1])
	methods := make([]byte, numMethods)
	if _, err := io.ReadFull(c.Conn, methods); err != nil {
		c.handshake <- fmt.Errorf("socks5: read methods: %w", err)
		return
	}

	// Select method
	selectedMethod := byte(authNoAcceptable)
	if c.auth == nil || c.auth.Authenticator == nil {
		for _, m := range methods {
			if m == authNone {
				selectedMethod = authNone
				break
			}
		}
	} else {
		for _, m := range methods {
			if m == authPassword {
				selectedMethod = authPassword
				break
			}
		}
	}

	c.Conn.Write([]byte{version5, selectedMethod})
	if selectedMethod == authNoAcceptable {
		c.handshake <- fmt.Errorf("socks5: no acceptable auth method")
		return
	}

	// Password auth if needed
	if selectedMethod == authPassword {
		if err := c.doPasswordAuth(); err != nil {
			c.handshake <- err
			return
		}
	}

	// Read request
	req := make([]byte, 4)
	if _, err := io.ReadFull(c.Conn, req); err != nil {
		c.handshake <- fmt.Errorf("socks5: read request: %w", err)
		return
	}
	if req[0] != version5 {
		c.handshake <- fmt.Errorf("socks5: bad request version: %d", req[0])
		return
	}
	cmd := req[1]

	switch cmd {
	case cmdConnect:
		c.handleConnect(req)
	case cmdBind:
		c.sendReply(repCommandNotSupported, nil)
		c.handshake <- fmt.Errorf("socks5: BIND not supported")
	case cmdUDPAssociate:
		c.sendReply(repCommandNotSupported, nil)
		c.handshake <- fmt.Errorf("socks5: UDP ASSOCIATE not supported")
	default:
		c.sendReply(repCommandNotSupported, nil)
		c.handshake <- fmt.Errorf("socks5: unknown command: %d", cmd)
	}
}

func (c *serverConn) doPasswordAuth() error {
	buf := make([]byte, 2)
	if _, err := io.ReadFull(c.Conn, buf); err != nil {
		return fmt.Errorf("socks5: read auth version: %w", err)
	}
	if buf[0] != 1 {
		return fmt.Errorf("socks5: bad auth version: %d", buf[0])
	}
	ulen := int(buf[1])
	uname := make([]byte, ulen)
	if _, err := io.ReadFull(c.Conn, uname); err != nil {
		return fmt.Errorf("socks5: read username: %w", err)
	}
	plen := make([]byte, 1)
	if _, err := io.ReadFull(c.Conn, plen); err != nil {
		return fmt.Errorf("socks5: read password length: %w", err)
	}
	passwd := make([]byte, plen[0])
	if _, err := io.ReadFull(c.Conn, passwd); err != nil {
		return fmt.Errorf("socks5: read password: %w", err)
	}

	if c.auth.Authenticator(string(uname), string(passwd)) {
		c.Conn.Write([]byte{1, 0})
		return nil
	}
	c.Conn.Write([]byte{1, 1})
	return fmt.Errorf("socks5: auth failed")
}

func (c *serverConn) handleConnect(req []byte) {
	host, port, err := parseAddr(c.Conn, req[3])
	if err != nil {
		c.sendReply(repGeneralFailure, nil)
		c.handshake <- err
		return
	}

	target := net.JoinHostPort(host, fmt.Sprintf("%d", port))
	remote, err := net.DialTimeout("tcp", target, 10*time.Second)
	if err != nil {
		c.sendReply(repHostUnreachable, nil)
		c.handshake <- fmt.Errorf("socks5: dial target: %w", err)
		return
	}

	// Send success with bound address
	localAddr := remote.LocalAddr().(*net.TCPAddr)
	c.sendReply(repSuccess, localAddr)
	c.handshake <- nil

	// Bidirectional copy
	go func() {
		io.Copy(remote, c.Conn)
		remote.Close()
	}()
	go func() {
		io.Copy(c.Conn, remote)
		c.Conn.Close()
	}()
}

func (c *serverConn) sendReply(code byte, bindAddr *net.TCPAddr) {
	var atyp byte
	var addr []byte
	var port uint16

	if bindAddr != nil {
		ip := bindAddr.IP
		if ip4 := ip.To4(); ip4 != nil {
			atyp = atypIPv4
			addr = ip4
		} else {
			atyp = atypIPv6
			addr = ip.To16()
		}
		port = uint16(bindAddr.Port)
	} else {
		atyp = atypIPv4
		addr = []byte{0, 0, 0, 0}
		port = 0
	}

	reply := []byte{version5, code, 0, atyp}
	reply = append(reply, addr...)
	portBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(portBytes, port)
	reply = append(reply, portBytes...)
	c.Conn.Write(reply)
}

// Read blocks until the SOCKS5 handshake completes.
func (c *serverConn) Read(p []byte) (int, error) {
	// Wait for handshake to complete
	err := <-c.handshake
	c.handshake <- err // put back for subsequent calls
	if err != nil {
		return 0, err
	}
	select {
	case <-c.ready:
	default:
		close(c.ready)
	}
	return c.Conn.Read(p)
}

func (c *serverConn) Write(p []byte) (int, error) {
	// Wait for handshake
	err := <-c.handshake
	c.handshake <- err
	if err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

func parseAddr(conn net.Conn, atyp byte) (string, int, error) {
	var host string
	var port int

	switch atyp {
	case atypIPv4:
		buf := make([]byte, 4)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return "", 0, err
		}
		host = net.IP(buf).String()
	case atypIPv6:
		buf := make([]byte, 16)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return "", 0, err
		}
		host = net.IP(buf).String()
	case atypDomain:
		buf := make([]byte, 1)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return "", 0, err
		}
		domainLen := buf[0]
		domain := make([]byte, domainLen)
		if _, err := io.ReadFull(conn, domain); err != nil {
			return "", 0, err
		}
		host = string(domain)
	default:
		return "", 0, fmt.Errorf("socks5: unknown address type: %d", atyp)
	}

	portBuf := make([]byte, 2)
	if _, err := io.ReadFull(conn, portBuf); err != nil {
		return "", 0, err
	}
	port = int(binary.BigEndian.Uint16(portBuf))
	return host, port, nil
}

var _ transport.Transport = (*Transport)(nil)
