package http11

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/textproto"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

const (
	proxySetupTimeout       = 10 * time.Second
	maxConnectTargetBytes   = 4096
	maxConnectResponseBytes = 64 * 1024
	maxConnectInterim       = 8
)

// validateAuthority only accepts the host:decimal-port form used by CONNECT.
// In particular, no HTTP delimiters, whitespace, or control bytes reach the wire.
func validateAuthority(authority string) error {
	if len(authority) == 0 || len(authority) > maxConnectTargetBytes {
		return fmt.Errorf("invalid authority length")
	}
	for i := 0; i < len(authority); i++ {
		if authority[i] <= ' ' || authority[i] >= 0x7f {
			return fmt.Errorf("invalid authority character")
		}
	}
	if strings.ContainsAny(authority, "/?#@\\") {
		return fmt.Errorf("invalid authority delimiter")
	}
	host, port, err := net.SplitHostPort(authority)
	if err != nil || host == "" || port == "" {
		return fmt.Errorf("authority requires a host and port")
	}
	if strings.HasPrefix(authority, "[") {
		addr, err := netip.ParseAddr(host)
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return fmt.Errorf("invalid IPv6 authority")
		}
	} else {
		for i := 0; i < len(host); i++ {
			c := host[i]
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-' || c == '_') {
				return fmt.Errorf("invalid authority host")
			}
		}
	}
	for i := 0; i < len(port); i++ {
		if port[i] < '0' || port[i] > '9' {
			return fmt.Errorf("authority requires a decimal port")
		}
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return fmt.Errorf("authority port out of range")
	}
	return nil
}

func proxyAddress(u *url.URL) (string, error) {
	if u == nil || u.Host == "" || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", fmt.Errorf("http: invalid proxy URL")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", fmt.Errorf("http: unsupported proxy scheme %q", u.Scheme)
	}
	if u.User != nil {
		return "", fmt.Errorf("http: proxy URL authentication is unsupported")
	}
	address := u.Host
	if u.Port() == "" {
		// An explicitly empty port is a configuration error, not a default.
		if strings.HasSuffix(address, ":") {
			return "", fmt.Errorf("http: invalid proxy port")
		}
		port := "80"
		if u.Scheme == "https" {
			port = "443"
		}
		address = net.JoinHostPort(u.Hostname(), port)
	}
	if err := validateAuthority(address); err != nil {
		return "", fmt.Errorf("http: invalid proxy address: %w", err)
	}
	return address, nil
}

func (t *Transport) connectViaProxy(ctx context.Context, target string) (conn transport.Conn, err error) {
	if err := validateAuthority(target); err != nil {
		return nil, fmt.Errorf("http: invalid CONNECT target: %w", err)
	}
	address, err := proxyAddress(t.proxyURL)
	if err != nil {
		return nil, err
	}
	setupCtx, cancel := context.WithTimeout(ctx, proxySetupTimeout)
	defer cancel()
	dialer := net.Dialer{}
	raw, err := dialer.DialContext(setupCtx, "tcp", address)
	if err != nil {
		if setupCtx.Err() != nil {
			err = setupCtx.Err()
		}
		return nil, fmt.Errorf("http: proxy connect: %w", err)
	}

	// Closing the socket interrupts both reads and writes, including contexts
	// canceled without a deadline. Stop and join the callback before handing the
	// stream to the caller so later cancellation cannot close a live tunnel.
	interrupted := make(chan struct{})
	stop := context.AfterFunc(setupCtx, func() {
		raw.Close()
		close(interrupted)
	})
	defer func() {
		if !stop() {
			<-interrupted
		}
		if setupCtx.Err() != nil {
			conn = nil
			err = fmt.Errorf("http: proxy setup: %w", setupCtx.Err())
		}
		if err != nil {
			raw.Close()
		}
	}()

	var proxyConn net.Conn = raw
	if t.proxyURL.Scheme == "https" {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if t.tlsConfig != nil {
			cfg = t.tlsConfig.Clone()
		}
		if cfg.InsecureSkipVerify {
			return nil, fmt.Errorf("http: HTTPS proxy requires certificate verification")
		}
		if cfg.ServerName == "" {
			cfg.ServerName = t.proxyURL.Hostname()
		}
		if cfg.MinVersion == 0 {
			cfg.MinVersion = tls.VersionTLS12
		}
		// CONNECT below speaks HTTP/1.1 even if the supplied config also offers h2.
		cfg.NextProtos = []string{"http/1.1"}
		tlsConn := tls.Client(raw, cfg)
		if err := tlsConn.HandshakeContext(setupCtx); err != nil {
			return nil, fmt.Errorf("http: HTTPS proxy handshake: %w", err)
		}
		proxyConn = tlsConn
	}
	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Host: target},
		Host:   target,
		Header: http.Header{"User-Agent": {""}},
	}
	if err := req.Write(proxyConn); err != nil {
		return nil, fmt.Errorf("http: write CONNECT: %w", err)
	}
	reader := bufio.NewReader(proxyConn)
	if err := readConnectResponse(reader); err != nil {
		return nil, err
	}
	return &streamConn{Conn: proxyConn, reader: reader}, nil
}

// readConnectHeader limits all status lines and headers, including informational
// responses, to a single byte budget. A large unterminated line is bounded too.
func readConnectHeader(reader *bufio.Reader, remaining *int) ([]byte, error) {
	var header []byte
	for *remaining > 0 {
		b, err := reader.ReadByte()
		if err != nil {
			return nil, fmt.Errorf("http: read CONNECT response: %w", err)
		}
		*remaining -= 1
		header = append(header, b)
		n := len(header)
		if b == '\n' && (n < 2 || header[n-2] != '\r') {
			return nil, fmt.Errorf("http: CONNECT response requires CRLF lines")
		}
		if n >= 4 && bytes.Equal(header[n-4:], []byte("\r\n\r\n")) {
			return header, nil
		}
	}
	return nil, fmt.Errorf("http: CONNECT response headers too large")
}

func readConnectResponse(reader *bufio.Reader) error {
	remaining := maxConnectResponseBytes
	for interim := 0; ; interim++ {
		header, err := readConnectHeader(reader, &remaining)
		if err != nil {
			return err
		}
		if err := validateConnectHeaders(header); err != nil {
			return err
		}
		tp := textproto.NewReader(bufio.NewReader(bytes.NewReader(header)))
		line, err := tp.ReadLine()
		if err != nil {
			return fmt.Errorf("http: CONNECT status line: %w", err)
		}
		proto, status, ok := strings.Cut(line, " ")
		code, _, _ := strings.Cut(status, " ")
		if !ok || (proto != "HTTP/1.0" && proto != "HTTP/1.1") || len(code) != 3 || code[0] < '1' || code[0] > '5' || code[1] < '0' || code[1] > '9' || code[2] < '0' || code[2] > '9' {
			return fmt.Errorf("http: malformed CONNECT status line")
		}
		for i := 0; i < len(line); i++ {
			if line[i] < ' ' && line[i] != '\t' || line[i] == 0x7f {
				return fmt.Errorf("http: invalid CONNECT status character")
			}
		}
		if _, err := tp.ReadMIMEHeader(); err != nil {
			return fmt.Errorf("http: malformed CONNECT response headers: %w", err)
		}
		statusCode, _ := strconv.Atoi(code)
		if statusCode >= 200 && statusCode < 300 {
			// Every byte after a successful CONNECT header belongs to the tunnel.
			// Content-Length and Transfer-Encoding are deliberately ignored; there
			// is no HTTP body to drain, close, or decode here.
			return nil
		}
		if statusCode < 100 || statusCode >= 200 || statusCode == http.StatusSwitchingProtocols {
			return fmt.Errorf("http: CONNECT failed with status %d", statusCode)
		}
		if interim >= maxConnectInterim {
			return fmt.Errorf("http: too many informational CONNECT responses")
		}
	}
}

func validateConnectHeaders(header []byte) error {
	lines := bytes.Split(header, []byte("\r\n"))
	for _, line := range lines[1 : len(lines)-2] {
		name, value, ok := bytes.Cut(line, []byte(":"))
		if !ok || len(name) == 0 {
			return fmt.Errorf("http: malformed CONNECT response headers")
		}
		for _, c := range name {
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || bytes.IndexByte([]byte("!#$%&'*+-.^_`|~"), c) >= 0) {
				return fmt.Errorf("http: malformed CONNECT response headers")
			}
		}
		for _, c := range value {
			if c < ' ' && c != '\t' || c == 0x7f {
				return fmt.Errorf("http: malformed CONNECT response headers")
			}
		}
	}
	return nil
}
